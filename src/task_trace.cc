// SPDX-License-Identifier: MIT
#include "task_trace.h"
#include "native_thread_id.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <stdexcept>
#include <thread>
#if defined(_WIN32)
#include <process.h>
#include "win32.h"
#define getpid _getpid
#else
#include <unistd.h>
#endif

namespace quixote::detail::task_trace {
namespace {
struct Event {
  uint64_t ns = 0, tid = 0, object = 0, task = 0, value = 0;
  Kind kind{};
};
constexpr const char* names[] = {
  "caller_begin", "caller_end", "query_create", "query_queue", "query_admit", "query_done",
  "context_ready", "task_submit", "worker_begin", "runtime_begin", "entry_locked", "entry_ready",
  "invoke_begin", "invoke_end", "complete_begin", "complete_locked", "complete_unlocked",
  "runtime_end", "body_end", "captures_released", "worker_end", "wait_begin", "wait_ready", "wait_return",
  "output_publish", "output_wait_begin", "output_wait_ready", "output_handoff",
  "caller_cpu", "worker_cpu", "initialization_begin", "initialization_owner",
  "initialization_built", "initialization_cpu", "initialization_end",
  "output_export_begin", "output_export_locked", "output_export_end",
  "read_handoff", "read_borrowed", "read_fallback", "read_handoff_error",
  "initialization_constructed", "zstd_begin", "zstd_end"
};
Recorder* recorder = nullptr;
std::atomic<uint64_t> next_id{1};
thread_local uint64_t caller_id = 0;
thread_local WorkerScope* worker = nullptr;
}  // namespace

struct Recorder::Impl {
  Impl(std::string directory, std::size_t capacity, bool tasks)
      : directory(std::move(directory)), capacity(capacity), tasks(tasks),
        events(std::make_unique<Event[]>(capacity)) {}
  void Add(Kind kind, const void* object, uint64_t task, uint64_t value, uint64_t time = 0) noexcept {
    if (!recording.load(std::memory_order_relaxed)) return;
    if (!tasks && (kind == Kind::context_ready || (task && kind != Kind::query_create))) return;
    const auto slot = size.fetch_add(1, std::memory_order_relaxed);
    if (slot < capacity) events[slot] = {time ? time : Now(), NativeThreadID(),
        uint64_t(reinterpret_cast<uintptr_t>(object)), task, value, kind};
  }
  void Stop() noexcept {
    // Called after executor close. The observer tail may still be finishing.
    while (active.load(std::memory_order_acquire)) std::this_thread::yield();
    recording.store(false, std::memory_order_relaxed);
  }
  uint64_t CPU() noexcept {
#if defined(_WIN32)
    uint64_t nanos = 0;
    if (!win32::ThreadCpuNanos(nanos)) clock_error.store(true, std::memory_order_relaxed);
    return nanos;
#else
    timespec time{};
    if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &time) != 0) {
      clock_error.store(true, std::memory_order_relaxed);
      return 0;
    }
    return uint64_t(time.tv_sec) * 1000000000 + time.tv_nsec;
#endif
  }
  uint64_t CPUElapsed(uint64_t begin) noexcept {
    const auto end = CPU();
    if (end < begin) {
      clock_error.store(true, std::memory_order_relaxed);
      return 0;
    }
    return end - begin;
  }
  std::string directory;
  std::size_t capacity;
  bool tasks;
  std::unique_ptr<Event[]> events;
  std::atomic<uint64_t> size{0}, active{0};
  std::atomic<bool> recording{false};
  std::atomic<bool> clock_error{false};
  uint64_t origin = 0, unix_ns = 0, cpu_resolution_ns = 0;
  bool saved = false;
};

uint64_t Now() noexcept {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
      std::chrono::steady_clock::now().time_since_epoch()).count();
}
uint64_t NextID() noexcept {
  return recorder ? next_id.fetch_add(1, std::memory_order_relaxed) : 0;
}
uint64_t CallerID() noexcept { return caller_id; }
void RegisterThread() noexcept { if (recorder) (void)NativeThreadID(); }
void Record(Kind kind, const void* object, uint64_t task, uint64_t value) noexcept {
  if (recorder) recorder->impl_->Add(kind, object, task, value);
}

Recorder::Recorder(std::string directory, std::size_t capacity) {
  if (directory.empty()) return;
  if (recorder) throw std::runtime_error("one task recorder per process");
  if (!capacity || !std::filesystem::path(directory).is_absolute() || !std::filesystem::is_directory(directory))
    throw std::runtime_error("task trace requires an existing absolute directory and positive capacity");
  timespec resolution{};
  if (clock_getres(CLOCK_THREAD_CPUTIME_ID, &resolution) != 0 ||
      resolution.tv_sec < 0 || resolution.tv_nsec < 0)
    throw std::runtime_error("cannot read thread CPU clock resolution");
  const auto cpu_resolution = uint64_t(resolution.tv_sec) * 1000000000 + resolution.tv_nsec;
  if (!cpu_resolution) throw std::runtime_error("invalid thread CPU clock resolution");
  const char* detail = std::getenv("QUIXOTE_TASK_TRACE_DETAIL");
  if (detail && std::strcmp(detail, "tasks") && std::strcmp(detail, "queries"))
    throw std::runtime_error("task trace detail must be tasks or queries");
  impl_ = std::make_unique<Impl>(std::move(directory), capacity,
                               !detail || std::strcmp(detail, "queries"));
  impl_->cpu_resolution_ns = cpu_resolution;
  recorder = this;
  RegisterThread();
}
Recorder::~Recorder() {
  if (impl_) { impl_->Stop(); recorder = nullptr; }
}
void Recorder::Start() noexcept {
  if (!impl_) return;
  impl_->origin = Now();
  impl_->unix_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count();
  impl_->recording.store(true, std::memory_order_relaxed);
}
std::string Recorder::Save() {
  if (!impl_) return {};
  if (impl_->saved) throw std::runtime_error("task trace already saved");
  // Runtime pending counts reach zero before the final observer instructions.
  impl_->Stop();
  impl_->saved = true;
  const auto total = impl_->size.load(), count = std::min<uint64_t>(total, impl_->capacity);
  // Preserve append order when a coarse native clock gives events the same tick.
  std::stable_sort(impl_->events.get(), impl_->events.get() + count,
            [](const Event& a, const Event& b) { return a.ns < b.ns; });
  const auto path = (std::filesystem::path(impl_->directory) /
      ("tasks-" + std::to_string(getpid()) + "-" + std::to_string(impl_->origin) + ".csv")).string();
  auto close = [](FILE* file) { std::fclose(file); };
  std::unique_ptr<FILE, decltype(close)> file(std::fopen(path.c_str(), "wx"), close);
  if (!file) throw std::runtime_error("cannot create task trace: " + path);
  std::fprintf(file.get(), "{\"format\":\"quixote-task-trace-v3\",\"detail\":\"%s\",\"pid\":%d,\"monotonic_ns\":%llu,"
      "\"unix_ns\":%llu,\"capacity\":%zu,\"events\":%llu,\"dropped\":%llu,"
      "\"thread_cpu_resolution_ns\":%llu,\"clock_error\":%s,\"zstd_scopes\":true}\n"
      "ns,tid,event,object,task,value\n", impl_->tasks ? "tasks" : "queries", int(getpid()),
      (unsigned long long)impl_->origin, (unsigned long long)impl_->unix_ns, impl_->capacity,
      (unsigned long long)count, (unsigned long long)(total - count),
      (unsigned long long)impl_->cpu_resolution_ns, impl_->clock_error.load() ? "true" : "false");
  for (uint64_t i = 0; i < count; ++i) {
    const auto& e = impl_->events[i];
    std::fprintf(file.get(), "%llu,%llu,%s,%llu,%llu,%llu\n",
        (unsigned long long)e.ns, (unsigned long long)e.tid, names[std::size_t(e.kind)],
        (unsigned long long)e.object, (unsigned long long)e.task, (unsigned long long)e.value);
  }
  if (std::fflush(file.get()) || std::ferror(file.get())) throw std::runtime_error("cannot write task trace: " + path);
  if (impl_->clock_error.load()) throw std::runtime_error("thread CPU clock failed: " + path);
  if (total > count) throw std::runtime_error("task trace overflow: " + path);
  return path;
}

CallerScope::CallerScope(bool short_query, uint64_t index) noexcept
    : id_(NextID()), previous_(caller_id), short_((index << 1) | short_query) {
  caller_id = id_;
  Record(Kind::caller_begin, reinterpret_cast<void*>(uintptr_t(id_)), 0, short_);
  if (recorder && recorder->impl_->recording.load(std::memory_order_relaxed)) {
    recorder_ = recorder;
    cpu_begin_ = recorder_->impl_->CPU();
  }
}
CallerScope::~CallerScope() {
  if (recorder_) {
    const auto cpu = recorder_->impl_->CPUElapsed(cpu_begin_);
    const auto end = Now();
    const auto* object = reinterpret_cast<void*>(uintptr_t(id_));
    recorder_->impl_->Add(Kind::caller_cpu, object, 0, cpu, end);
    recorder_->impl_->Add(Kind::caller_end, object, 0, short_, end);
  } else {
    Record(Kind::caller_end, reinterpret_cast<void*>(uintptr_t(id_)), 0, short_);
  }
  caller_id = previous_;
}
WorkerScope::WorkerScope() noexcept {
  if (!recorder || !recorder->impl_->recording.load(std::memory_order_relaxed)) return;
  recorder_ = recorder;
  recorder_->impl_->active.fetch_add(1, std::memory_order_relaxed);
  if (recorder_->impl_->tasks) {
    begin_ = Now();
    cpu_begin_ = recorder_->impl_->CPU();
  }
  previous_ = worker;
  worker = this;
}
WorkerScope::~WorkerScope() {
  if (!recorder_) return;
  if (task_ && recorder_->impl_->tasks) {
    const auto cpu = recorder_->impl_->CPUElapsed(cpu_begin_);
    const auto end = Now();
    recorder_->impl_->Add(Kind::worker_cpu, query_, task_, cpu, end);
    recorder_->impl_->Add(Kind::worker_end, query_, task_, value_, end);
  }
  worker = previous_;
  // Last observer-state access: its owner can be destroyed after this decrement.
  recorder_->impl_->active.fetch_sub(1, std::memory_order_release);
}
void WorkerScope::Attach(const void* query, uint64_t task, uint64_t value) noexcept {
  query_ = query; task_ = task; value_ = value;
  if (recorder_) recorder_->impl_->Add(Kind::worker_begin, query_, task_, value_, begin_);
}
void WorkerScope::FinishHandoff() noexcept {
  if (!recorder_) return;
  if (task_ && recorder_->impl_->tasks) {
    Mark(Kind::body_end);
    Mark(Kind::captures_released);
    const auto cpu = recorder_->impl_->CPUElapsed(cpu_begin_);
    const auto end = Now();
    recorder_->impl_->Add(Kind::worker_cpu, query_, task_, cpu, end);
    recorder_->impl_->Add(Kind::worker_end, query_, task_, value_, end);
    begin_ = end;
    cpu_begin_ = recorder_->impl_->CPU();
  }
  query_ = nullptr;
  task_ = 0;
  value_ = 0;
}
void WorkerScope::Mark(Kind kind) const noexcept {
  if (task_) Record(kind, query_, task_, value_);
}
void WorkerScope::MarkQuery(Kind kind) const noexcept {
  if (task_) Record(kind, query_);
}
void WorkerScope::InitializationEnd(uint64_t cpu_ns) const noexcept {
  if (!task_ || !recorder_) return;
  const auto end = Now();
  recorder_->impl_->Add(Kind::initialization_cpu, query_, task_, cpu_ns, end);
  recorder_->impl_->Add(Kind::initialization_end, query_, task_, value_, end);
}
InitializationScope::InitializationScope(bool enabled) noexcept {
  if (!enabled || !worker || !recorder ||
      !recorder->impl_->tasks ||
      !recorder->impl_->recording.load(std::memory_order_relaxed)) return;
  recorder_ = recorder;
  Mark(Kind::initialization_begin);
  cpu_begin_ = recorder_->impl_->CPU();
}
InitializationScope::~InitializationScope() {
  if (recorder_) worker->InitializationEnd(recorder_->impl_->CPUElapsed(cpu_begin_));
}
void Mark(Kind kind) noexcept { if (worker) worker->Mark(kind); }
void MarkQuery(Kind kind) noexcept { if (worker) worker->MarkQuery(kind); }
void FinishHandoff() noexcept { if (worker) worker->FinishHandoff(); }
RuntimeScope::RuntimeScope(const void* query, uint64_t task, uint64_t value) noexcept {
  if (worker) worker->Attach(query, task, value);
  Mark(Kind::runtime_begin);
}
RuntimeScope::~RuntimeScope() { Mark(Kind::runtime_end); }
}  // namespace quixote::detail::task_trace
