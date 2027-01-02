// SPDX-License-Identifier: MIT
#include "sql/diagnostics.h"

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstdint>
#include <limits>
#include <memory>
#include <memory_resource>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "batch.h"
#include "memory.h"
#include "nested.h"
#include "quixote/error.h"
#include "runtime.h"
#include "scan.h"
#include "utf8_check.h"

namespace quixote::sql {
namespace {

enum class DiagnosticsKind : uint8_t { Memory, Spill, Settings, Queries };

std::string_view KindName(DiagnosticsKind kind) noexcept {
  switch (kind) {
    case DiagnosticsKind::Memory: return "quixote_memory";
    case DiagnosticsKind::Spill: return "quixote_spill";
    case DiagnosticsKind::Settings: return "quixote_settings";
    case DiagnosticsKind::Queries: return "quixote_queries";
  }
  return "";
}

std::string_view StateName(ExecutionState state) noexcept {
  switch (state) {
    case ExecutionState::Queued: return "queued";
    case ExecutionState::Admitted: return "admitted";
    case ExecutionState::Stopping: return "stopping";
  }
  return "";
}

int64_t ClampInt64(uint64_t value) noexcept {
  return static_cast<int64_t>(std::min<uint64_t>(value, static_cast<uint64_t>(std::numeric_limits<int64_t>::max())));
}

detail::CellValue Int64Cell(int64_t value) noexcept { return {true, value, {}, {}}; }
detail::CellValue Float64Cell(double value) noexcept {
  return {true, std::bit_cast<uint64_t>(value), {}, {}};
}
detail::CellValue TextCell(std::string_view text) noexcept { return {true, 0, text, {}}; }

const Schema& SchemaFor(DiagnosticsKind kind) {
  switch (kind) {
    case DiagnosticsKind::Memory: {
      static const Schema kSchema{{
          {"active_reserved_bytes", Type::Int64, false, {}},
          {"working_live_bytes", Type::Int64, false, {}},
          {"held_bytes", Type::Int64, false, {}},
          {"imported_logical_bytes", Type::Int64, false, {}},
          {"metadata_logical_bytes", Type::Int64, false, {}},
          {"peak_working_bytes", Type::Int64, false, {}},
          {"peak_reserved_bytes", Type::Int64, false, {}},
          {"peak_held_bytes", Type::Int64, false, {}},
          {"spilled_bytes", Type::Int64, false, {}},
          {"peak_spilled_bytes", Type::Int64, false, {}},
          {"total_spilled_bytes", Type::Int64, false, {}},
          {"kept_bytes", Type::Int64, false, {}},
      }};
      return kSchema;
    }
    case DiagnosticsKind::Spill: {
      static const Schema kSchema{{
          {"spilled_bytes", Type::Int64, false, {}},
          {"peak_spilled_bytes", Type::Int64, false, {}},
          {"total_spilled_bytes", Type::Int64, false, {}},
          {"max_spill_bytes", Type::Int64, false, {}},
      }};
      return kSchema;
    }
    case DiagnosticsKind::Settings: {
      static const Schema kSchema{{
          {"name", Type::Utf8, false, {}},
          {"value", Type::Utf8, false, {}},
          {"scope", Type::Utf8, false, {}},
          {"unit", Type::Utf8, false, {}},
      }};
      return kSchema;
    }
    case DiagnosticsKind::Queries: {
      static const Schema kSchema{{
          {"execution_id", Type::Int64, false, {}},
          {"session_id", Type::Int64, false, {}},
          {"state", Type::Utf8, false, {}},
          {"elapsed_ms", Type::Float64, false, {}},
          {"admission_wait_ms", Type::Float64, false, {}},
          {"memory_limit", Type::Int64, false, {}},
          {"reserved_bytes", Type::Int64, false, {}},
          {"tag", Type::Utf8, false, {}},
      }};
      return kSchema;
    }
  }
  throw EngineError(ErrorCode::Internal, "unknown diagnostics kind");
}

struct SettingRow {
  std::string_view name;
  std::string value;
  std::string_view scope;
  std::string_view unit;
};

std::vector<SettingRow> BuildSettingRows(const detail::DiagnosticsSnapshot& snap) {
  std::vector<SettingRow> rows;
  rows.reserve(snap.runtime_diagnostics ? 8 : 2);
  rows.push_back({"query_memory_limit", std::to_string(snap.query_memory_limit), "session", "bytes"});
  rows.push_back({"runtime_diagnostics", snap.runtime_diagnostics ? "true" : "false", "session", "boolean"});
  if (snap.runtime_diagnostics) {
    rows.push_back({"cpu_threads", std::to_string(snap.cpu_threads), "runtime", "count"});
    rows.push_back({"io_threads", std::to_string(snap.io_threads), "runtime", "count"});
    rows.push_back({"memory_limit", std::to_string(snap.memory_limit), "runtime", "bytes"});
    rows.push_back({"kept_memory_limit", std::to_string(snap.kept_memory_limit), "runtime", "bytes"});
    rows.push_back({"spill_enabled", snap.spill_enabled ? "true" : "false", "runtime", "boolean"});
    rows.push_back({"max_spill_bytes", std::to_string(snap.max_spill_bytes), "runtime", "bytes"});
  }
  return rows;
}

int64_t MemoryField(const MemoryStats& m, size_t col) noexcept {
  switch (col) {
    case 0: return ClampInt64(m.active_reserved_bytes);
    case 1: return ClampInt64(m.working_live_bytes);
    case 2: return ClampInt64(m.held_bytes);
    case 3: return ClampInt64(m.imported_logical_bytes);
    case 4: return ClampInt64(m.metadata_logical_bytes);
    case 5: return ClampInt64(m.peak_working_bytes);
    case 6: return ClampInt64(m.peak_reserved_bytes);
    case 7: return ClampInt64(m.peak_held_bytes);
    case 8: return ClampInt64(m.spilled_bytes);
    case 9: return ClampInt64(m.peak_spilled_bytes);
    case 10: return ClampInt64(m.total_spilled_bytes);
    case 11: return ClampInt64(m.kept_bytes);
    default: return 0;
  }
}

int64_t SpillField(const detail::DiagnosticsSnapshot& snap, size_t col) noexcept {
  switch (col) {
    case 0: return ClampInt64(snap.memory.spilled_bytes);
    case 1: return ClampInt64(snap.memory.peak_spilled_bytes);
    case 2: return ClampInt64(snap.memory.total_spilled_bytes);
    case 3: return ClampInt64(snap.max_spill_bytes);
    default: return 0;
  }
}

std::string_view SettingField(const SettingRow& row, size_t col) noexcept {
  switch (col) {
    case 0: return row.name;
    case 1: return row.value;
    case 2: return row.scope;
    case 3: return row.unit;
    default: return {};
  }
}

std::string_view SanitizeUtf8(std::string_view input, std::pmr::string& out) {
  const auto* data = reinterpret_cast<const uint8_t*>(input.data());
  const size_t size = input.size();
  if (detail::ValidUtf8(data, size)) return input;
  out.clear();
  out.reserve(size);
  for (size_t i = 0; i < size;) {
    const uint8_t first = data[i];
    if (first < 0x80) {
      out.push_back(static_cast<char>(first));
      ++i;
      continue;
    }
    const int more = first >= 0xc2 && first <= 0xdf ? 1
                   : (first & 0xf0) == 0xe0 ? 2
                   : first >= 0xf0 && first <= 0xf4 ? 3 : 0;
    if (more && size - i > static_cast<size_t>(more)) {
      const uint8_t low = first == 0xe0 ? 0xa0 : first == 0xf0 ? 0x90 : 0x80;
      const uint8_t high = first == 0xed ? 0x9f : first == 0xf4 ? 0x8f : 0xbf;
      bool ok = data[i + 1] >= low && data[i + 1] <= high;
      for (int k = 2; ok && k <= more; ++k) ok = (data[i + k] & 0xc0) == 0x80;
      if (ok) {
        out.append(input.data() + i, static_cast<size_t>(more + 1));
        i += static_cast<size_t>(more + 1);
        continue;
      }
    }
    out.append("\xEF\xBF\xBD", 3);
    ++i;
  }
  return out;
}

class DiagnosticsScanState final : public detail::ScanState {
 public:
  DiagnosticsScanState(DiagnosticsKind kind, const detail::SessionBinding& binding,
                       detail::DiagnosticsSnapshot snapshot,
                       std::shared_ptr<detail::QueryBudget> budget,
                       detail::ScanProjection projection, std::size_t contexts)
      : kind_(kind),
        snapshot_(std::move(snapshot)),
        budget_(std::move(budget)),
        resource_(budget_),
        settings_(kind == DiagnosticsKind::Settings ? BuildSettingRows(snapshot_) : std::vector<SettingRow>{}),
        queries_(&resource_),
        projection_(std::move(projection)),
        slots_(std::max<std::size_t>(1, contexts)) {
    if (kind_ == DiagnosticsKind::Queries) {
      const bool include_tag =
          std::ranges::find(projection_.outputs, size_t{7}) != projection_.outputs.end() ||
          std::ranges::find(projection_.filters, size_t{7}) != projection_.filters.end();
      detail::RuntimeAccess::SnapshotExecutions(binding, queries_, include_tag);
      total_rows_ = queries_.size();
    } else {
      total_rows_ = kind_ == DiagnosticsKind::Settings ? settings_.size() : 1;
    }
  }

  detail::ScanResult Next(detail::QueryState&, std::size_t context, uint64_t max_rows,
                          detail::ScanWork&) override {
    const uint64_t start = next_row_.load(std::memory_order_relaxed);
    if (start >= total_rows_) return {detail::ScanStatus::Finished, {}, 0, 0};
    const uint64_t step = std::max<uint64_t>(1, std::min<uint64_t>(max_rows, total_rows_ - start));
    const uint64_t claimed = next_row_.fetch_add(step, std::memory_order_relaxed);
    if (claimed >= total_rows_) return {detail::ScanStatus::Finished, {}, 0, 0};
    const uint64_t count = std::min<uint64_t>(step, total_rows_ - claimed);

    auto& slot = slots_[context];
    slot.start = static_cast<size_t>(claimed);
    slot.count = static_cast<size_t>(count);
    slot.indices.resize(slot.count);
    for (size_t i = 0; i < slot.count; ++i) slot.indices[i] = slot.start + i;

    const auto& cols = projection_.filtering ? projection_.filters : projection_.outputs;
    slot.active.clear();
    slot.active.reserve(cols.size());
    for (size_t col : cols) slot.active.push_back(BuildColumn(col, slot.indices));
    return {detail::ScanStatus::Ready, slot.active, count, claimed};
  }

  std::optional<std::span<const detail::Column>> BorrowOutput(std::size_t context, uint32_t rows) override {
    auto& slot = slots_[context];
    if (rows == 0) {
      slot.hydrated.clear();
      return std::span<const detail::Column>{slot.hydrated};
    }
    if (!projection_.filtering) return std::span<const detail::Column>{slot.active};
    slot.hydrated.clear();
    slot.hydrated.reserve(projection_.outputs.size());
    for (size_t col : projection_.outputs) slot.hydrated.push_back(BuildColumn(col, slot.indices));
    return std::span<const detail::Column>{slot.hydrated};
  }

  detail::ScanOutput Hydrate(std::size_t context, uint32_t /*rows*/,
                             std::span<const uint32_t> selection) override {
    auto& slot = slots_[context];
    slot.selected.resize(selection.size());
    for (size_t i = 0; i < selection.size(); ++i) slot.selected[i] = slot.start + selection[i];
    slot.hydrated.clear();
    slot.hydrated.reserve(projection_.outputs.size());
    for (size_t col : projection_.outputs) slot.hydrated.push_back(BuildColumn(col, slot.selected));
    return {slot.hydrated, true};
  }

 private:
  struct ContextSlot {
    size_t start = 0;
    size_t count = 0;
    std::vector<size_t> indices;
    std::vector<size_t> selected;
    std::vector<detail::Column> active;
    std::vector<detail::Column> hydrated;
  };

  detail::Column BuildColumn(size_t col, std::span<const size_t> row_indices) {
    const auto& field = SchemaFor(kind_).fields[col];
    if (kind_ == DiagnosticsKind::Memory) {
      const int64_t val = MemoryField(snapshot_.memory, col);
      return detail::PackCells(budget_, field.type, row_indices.size(),
                               [val](size_t) { return Int64Cell(val); });
    }
    if (kind_ == DiagnosticsKind::Spill) {
      const int64_t val = SpillField(snapshot_, col);
      return detail::PackCells(budget_, field.type, row_indices.size(),
                               [val](size_t) { return Int64Cell(val); });
    }
    if (kind_ == DiagnosticsKind::Queries) {
      if (col == 7) {
        std::pmr::string scratch(&resource_);
        return detail::PackCells(budget_, field.type, row_indices.size(), [&](size_t i) {
          const auto& q = queries_[row_indices[i]];
          const std::string_view raw = q.tag ? std::string_view(*q.tag) : std::string_view{};
          return TextCell(SanitizeUtf8(raw, scratch));
        });
      }
      return detail::PackCells(budget_, field.type, row_indices.size(), [&](size_t i) {
        const auto& q = queries_[row_indices[i]];
        switch (col) {
          case 0: return Int64Cell(ClampInt64(q.execution_id));
          case 1: return Int64Cell(ClampInt64(q.session_id));
          case 2: return TextCell(StateName(q.state));
          case 3: return Float64Cell(static_cast<double>(q.elapsed_ns) / 1e6);
          case 4: return Float64Cell(static_cast<double>(q.admission_wait_ns) / 1e6);
          case 5: return Int64Cell(ClampInt64(q.memory_limit));
          case 6: return Int64Cell(ClampInt64(q.reserved_bytes));
          default: return detail::CellValue{};
        }
      });
    }
    return detail::PackCells(budget_, field.type, row_indices.size(), [&](size_t i) {
      return TextCell(SettingField(settings_[row_indices[i]], col));
    });
  }

  DiagnosticsKind kind_;
  detail::DiagnosticsSnapshot snapshot_;
  std::shared_ptr<detail::QueryBudget> budget_;
  detail::BudgetResource resource_;
  std::vector<SettingRow> settings_;
  std::pmr::vector<detail::ExecutionSnapshotRow> queries_;
  uint64_t total_rows_ = 0;
  detail::ScanProjection projection_;
  std::vector<ContextSlot> slots_;
  std::atomic<uint64_t> next_row_{0};
};

class DiagnosticsScanPlan final : public detail::ScanPlan {
 public:
  DiagnosticsScanPlan(detail::SessionBinding binding, DiagnosticsKind kind)
      : binding_(std::move(binding)), kind_(kind) {}

  const Schema& schema() const override { return SchemaFor(kind_); }
  const char* ProfileName() const override { return "DiagnosticsScan"; }
  bool IsInMemory() const override { return true; }
  bool HasNoNulls(size_t) const override { return true; }

  std::unique_ptr<detail::ScanState> Open(std::shared_ptr<detail::QueryBudget> budget,
                                          const detail::ScanProjection& projection,
                                          std::size_t contexts,
                                          std::span<const detail::ScanKeyFilter>) const override {
    if (kind_ == DiagnosticsKind::Queries) {
      return std::make_unique<DiagnosticsScanState>(kind_, binding_, detail::DiagnosticsSnapshot{},
                                                    std::move(budget), projection, contexts);
    }
    auto snap = detail::RuntimeAccess::SnapshotDiagnostics(binding_);
    if (kind_ != DiagnosticsKind::Settings && !snap.runtime_diagnostics) {
      throw EngineError(ErrorCode::Invalid,
                        std::string(KindName(kind_)) +
                            "() requires runtime diagnostics permission on this session; "
                            "call Session::SetRuntimeDiagnostics(true)");
    }
    return std::make_unique<DiagnosticsScanState>(kind_, binding_, std::move(snap),
                                                  std::move(budget), projection, contexts);
  }

 private:
  detail::SessionBinding binding_;
  DiagnosticsKind kind_;
};

}  // namespace

bool IsDiagnosticsTableFunction(std::string_view folded_name) noexcept {
  return folded_name == "quixote_memory" || folded_name == "quixote_queries" ||
         folded_name == "quixote_settings" || folded_name == "quixote_spill";
}

std::shared_ptr<detail::ScanPlan> MakeDiagnosticsScan(const Session& session,
                                                      std::string_view folded_name) {
  std::optional<DiagnosticsKind> kind;
  if (folded_name == "quixote_memory") kind = DiagnosticsKind::Memory;
  else if (folded_name == "quixote_queries") kind = DiagnosticsKind::Queries;
  else if (folded_name == "quixote_settings") kind = DiagnosticsKind::Settings;
  else if (folded_name == "quixote_spill") kind = DiagnosticsKind::Spill;
  if (!kind) return nullptr;
  return std::make_shared<DiagnosticsScanPlan>(detail::RuntimeAccess::Bind(session), *kind);
}

}  // namespace quixote::sql
