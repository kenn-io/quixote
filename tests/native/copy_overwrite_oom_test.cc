// SPDX-License-Identifier: MIT
// COPY ... TO over an existing file must never fail with an allocation error after
// the replacement file has already been renamed into place.
#include <atomic>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <new>
#include <optional>
#include <string>
#include <vector>

#include "batch.h"
#include "check.h"
#include "quixote/parquet.h"
#include "quixote/query.h"
#include "quixote/runtime.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "test_platform.h"
#if defined(QUIXOTE_TEST_VORTEX)
#include "quixote/vortex.h"
#endif

namespace {
// Process-wide allocation fault injector covering both caller and worker threads.
std::atomic<int64_t> g_remaining{-1};
std::atomic<bool> g_only_one{false};
std::atomic<int64_t> g_count{0};
std::atomic<bool> g_counting{false};

void FreeAligned(void* ptr) noexcept {
#if defined(_WIN32)
  _aligned_free(ptr);
#else
  std::free(ptr);
#endif
}

void CheckAllocation() {
  if (g_counting.load(std::memory_order_relaxed))
    g_count.fetch_add(1, std::memory_order_relaxed);
  int64_t cur = g_remaining.load(std::memory_order_relaxed);
  while (cur >= 0) {
    if (cur == 0) {
      if (g_only_one.load(std::memory_order_relaxed)) {
        if (!g_remaining.compare_exchange_weak(cur, -1, std::memory_order_relaxed)) continue;
      }
      throw std::bad_alloc();
    }
    if (g_remaining.compare_exchange_weak(cur, cur - 1, std::memory_order_relaxed)) return;
  }
}

struct DisableGuard {
  ~DisableGuard() {
    g_remaining.store(-1, std::memory_order_relaxed);
    g_counting.store(false, std::memory_order_relaxed);
  }
};
}  // namespace

void* operator new(std::size_t size) {
  CheckAllocation();
  if (auto* ptr = std::malloc(size ? size : 1)) return ptr;
  throw std::bad_alloc();
}
void* operator new[](std::size_t size) { return ::operator new(size); }
void* operator new(std::size_t size, std::align_val_t alignment) {
  CheckAllocation();
  void* ptr = nullptr;
  const auto requested = static_cast<std::size_t>(alignment);
  const auto actual = requested < sizeof(void*) ? sizeof(void*) : requested;
#if defined(_WIN32)
  if ((ptr = _aligned_malloc(size ? size : 1, actual))) return ptr;
#else
  if (posix_memalign(&ptr, actual, size ? size : 1) == 0) return ptr;
#endif
  throw std::bad_alloc();
}
void* operator new[](std::size_t size, std::align_val_t alignment) { return ::operator new(size, alignment); }
void* operator new(std::size_t size, const std::nothrow_t&) noexcept {
  try { return ::operator new(size); } catch (...) { return nullptr; }
}
void* operator new[](std::size_t size, const std::nothrow_t&) noexcept {
  try { return ::operator new(size); } catch (...) { return nullptr; }
}
void* operator new(std::size_t size, std::align_val_t alignment, const std::nothrow_t&) noexcept {
  try { return ::operator new(size, alignment); } catch (...) { return nullptr; }
}
void* operator new[](std::size_t size, std::align_val_t alignment, const std::nothrow_t&) noexcept {
  try { return ::operator new(size, alignment); } catch (...) { return nullptr; }
}
void operator delete(void* ptr, const std::nothrow_t&) noexcept { std::free(ptr); }
void operator delete[](void* ptr, const std::nothrow_t&) noexcept { std::free(ptr); }
void operator delete(void* ptr, std::align_val_t, const std::nothrow_t&) noexcept { FreeAligned(ptr); }
void operator delete[](void* ptr, std::align_val_t, const std::nothrow_t&) noexcept { FreeAligned(ptr); }
void operator delete(void* ptr) noexcept { std::free(ptr); }
void operator delete[](void* ptr) noexcept { std::free(ptr); }
void operator delete(void* ptr, std::size_t) noexcept { std::free(ptr); }
void operator delete[](void* ptr, std::size_t) noexcept { std::free(ptr); }
void operator delete(void* ptr, std::align_val_t) noexcept { FreeAligned(ptr); }
void operator delete[](void* ptr, std::align_val_t) noexcept { FreeAligned(ptr); }
void operator delete(void* ptr, std::size_t, std::align_val_t) noexcept { FreeAligned(ptr); }
void operator delete[](void* ptr, std::size_t, std::align_val_t) noexcept { FreeAligned(ptr); }

namespace {
using namespace quixote;

int64_t ReadSingleInt64(const Table& table) {
  CHECK(table.num_rows() == 1);
  CHECK(table.batches().size() == 1);
  const auto cols = detail::Columns(table.batches()[0]);
  int64_t value = 0;
  std::memcpy(&value, cols[0].values.data() + cols[0].offset * sizeof(int64_t), sizeof(int64_t));
  return value;
}

void VerifyOverwriteOom(Session& session, const std::filesystem::path& path,
                        const std::function<void()>& write_old,
                        const std::function<void()>& write_new,
                        const std::function<int64_t()>& read_value) {
  // Warm up worker threads and count allocations of a clean overwrite.
  write_old();
  write_new();
  CHECK(read_value() == 2);

  write_old();
  g_count.store(0, std::memory_order_relaxed);
  g_counting.store(true, std::memory_order_relaxed);
  write_new();
  g_counting.store(false, std::memory_order_relaxed);
  const int64_t total = g_count.load(std::memory_order_relaxed);
  CHECK(total > 0);
  CHECK(read_value() == 2);

  // Test failing a single allocation at every index across the entire overwrite,
  // and also sustained failure from every index in the tail (which covers the rename).
  auto run_case = [&](int64_t at, bool single) {
    write_old();
    CHECK(read_value() == 1);
    bool threw = false;
    {
      DisableGuard guard;
      g_only_one.store(single, std::memory_order_relaxed);
      g_remaining.store(at, std::memory_order_relaxed);
      try {
        write_new();
      } catch (...) {
        threw = true;
      }
    }
    const int64_t on_disk = read_value();
    CHECK(on_disk == 1 || on_disk == 2);
    // Core invariant: once the new file is renamed into place, the operation must succeed.
    if (on_disk == 2) CHECK(!threw);
    if (threw) CHECK(on_disk == 1);
  };

  for (int64_t at = 0; at <= total + 16; ++at) run_case(at, true);
  const int64_t tail_start = total > 64 ? total - 64 : 0;
  for (int64_t at = tail_start; at <= total + 16; ++at) run_case(at, false);

  // No leftover temporary files alongside target.
  int files = 0;
  for (const auto& entry : std::filesystem::directory_iterator(path.parent_path())) {
    if (entry.path().filename().string().starts_with(path.filename().string())) ++files;
  }
  CHECK(files == 1);
}

void CopyOverwriteParquet() {
  const auto dir = MakeTestDirectory("copy_overwrite_oom_pq");
  const auto path = dir / "out.parquet";
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 32 << 20);
  EnableParquetSql(session);

  const std::string escaped = path.string();
  const auto write_old = [&] {
    session.Execute("COPY (SELECT CAST(1 AS BIGINT) AS id) TO '" + escaped + "' (OVERWRITE true)");
  };
  const auto write_new_sql = [&] {
    session.Execute("COPY (SELECT CAST(2 AS BIGINT) AS id) TO '" + escaped + "' (OVERWRITE true)");
  };
  const auto write_new_api = [&] {
    WriteParquet(session.Sql("SELECT CAST(2 AS BIGINT) AS id"), escaped, {.overwrite = true});
  };
  const auto read_val = [&] { return ReadSingleInt64(ScanParquet(session, escaped).Collect()); };

  VerifyOverwriteOom(session, path, write_old, write_new_sql, read_val);
  VerifyOverwriteOom(session, path, write_old, write_new_api, read_val);
  std::filesystem::remove_all(dir);
}

#if defined(QUIXOTE_TEST_VORTEX)
void CopyOverwriteVortex() {
  const auto dir = MakeTestDirectory("copy_overwrite_oom_vx");
  const auto path = dir / "out.vortex";
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 32 << 20);
  EnableVortexSql(session);

  const std::string escaped = path.string();
  const auto write_old = [&] {
    session.Execute("COPY (SELECT CAST(1 AS BIGINT) AS id) TO '" + escaped + "' (FORMAT vortex, OVERWRITE true)");
  };
  const auto write_new_sql = [&] {
    session.Execute("COPY (SELECT CAST(2 AS BIGINT) AS id) TO '" + escaped + "' (FORMAT vortex, OVERWRITE true)");
  };
  const auto read_val = [&] { return ReadSingleInt64(ScanVortex(session, escaped).Collect()); };

  VerifyOverwriteOom(session, path, write_old, write_new_sql, read_val);
  std::filesystem::remove_all(dir);
}
#endif
}  // namespace

int main() {
  RUN(CopyOverwriteParquet());
#if defined(QUIXOTE_TEST_VORTEX)
  RUN(CopyOverwriteVortex());
#endif
  std::cout << "copy_overwrite_oom tests passed\n";
}
