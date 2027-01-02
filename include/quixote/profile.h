// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#include <optional>
#include <memory>
#include <string>
#include <vector>
#include "quixote/export.h"

namespace quixote {
namespace detail {
class QueryProfiler;
struct BudgetState;
struct MemoryLedger;

// Tracks the native snapshot and copies returned by value through the SDK.
class QUIXOTE_EXPORT ProfileLease {
 public:
  ProfileLease() = default;
  ~ProfileLease();
  ProfileLease(const ProfileLease&);
  ProfileLease(ProfileLease&&) noexcept = default;
  ProfileLease& operator=(ProfileLease&&) noexcept;
 private:
  friend class QueryProfiler;
  bool Reserve(uint64_t bytes);
  void ReleaseWorking(uint64_t bytes);
  uint64_t Available() const;
  void Export(uint64_t retained);
  std::shared_ptr<MemoryLedger> ledger_;
  std::shared_ptr<BudgetState> working_;
  uint64_t bytes_ = 0;
};
}  // namespace detail

struct OperatorProfile {
  uint32_t id = 0;
  std::optional<uint32_t> parent_id;
  std::string name, detail;
  uint64_t rows_in = 0, rows_out = 0, batches_in = 0, batches_out = 0;
  uint64_t wall_ns = 0, cpu_ns = 0, io_bytes = 0, io_ns = 0, io_reads = 0;
  uint64_t row_groups_total = 0, row_groups_pruned = 0, bloom_filter_row_groups_pruned = 0, bloom_filters_omitted = 0;
  uint64_t pages_total = 0, pages_pruned = 0;
  uint64_t runtime_filter_rows_in = 0, runtime_filter_rows_pruned = 0;
  uint64_t build_rows = 0, probe_rows = 0, build_ns = 0, probe_ns = 0;
  uint64_t spill_bytes_written = 0, spill_bytes_read = 0, spill_ns = 0;
  uint64_t peak_working_bytes = 0;
  // First and last activity relative to query start. Wall and CPU sum worker intervals.
  uint64_t start_ns = 0, end_ns = 0;
};
struct TraceSpan {
  uint64_t span_id = 0, parent_span_id = 0;
  uint32_t operator_id = 0, thread_id = 0;
  std::string name;
  uint64_t start_ns = 0, end_ns = 0, cpu_ns = 0, rows = 0, bytes = 0;
};
struct QUIXOTE_EXPORT QueryProfile {
 private:
  friend class detail::QueryProfiler;
  detail::ProfileLease lease_;
 public:
  QueryProfile() = default;
  QueryProfile(const QueryProfile&) = default;
  QueryProfile(QueryProfile&&) noexcept = default;
  QueryProfile& operator=(QueryProfile&&) noexcept = default;
  QueryProfile& operator=(const QueryProfile&);
  uint64_t total_wall_ns = 0, total_cpu_ns = 0, start_unix_ns = 0;
  uint64_t peak_working_bytes = 0, peak_reserved_bytes = 0, peak_spilled_bytes = 0, total_spilled_bytes = 0;
  // How much memory the query could use in the end. If nobody has set its limit, that can be more than the limit of its session.
  uint64_t memory_limit = 0;
  uint32_t cpu_threads = 0, io_threads = 0;
  // How many of `cpu_threads` the query took at most. If it took fewer because it has little to do, this is the CPU time
  // that was estimated before it ran, else 0.
  uint32_t query_threads = 0;
  uint64_t estimated_cpu_ns = 0;
  uint64_t spans_dropped = 0;
  std::vector<OperatorProfile> operators;
  std::vector<TraceSpan> spans;
  std::string trace_id;
  std::string Summary() const;
  std::string ToJson() const;
  std::string ToOtelJson() const;
  std::string ToChromeTraceJson() const;
};
}  // namespace quixote
