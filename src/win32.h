// SPDX-License-Identifier: MIT
// Windows file helpers. Include only from source files built for Windows.
#pragma once
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>

#include <cstdint>
#include <string>
#include <string_view>
#include <system_error>

#include "quixote/error.h"

namespace quixote::detail::win32 {
inline std::string ErrorText(DWORD code) { return std::system_category().message(static_cast<int>(code)); }

// Paths arrive as UTF-8; Windows file APIs take UTF-16.
inline std::wstring Widen(std::string_view text) {
  if (text.empty()) return {};
  const auto size = static_cast<int>(text.size());
  const int n = MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, text.data(), size, nullptr, 0);
  if (n <= 0) throw EngineError(ErrorCode::Invalid, "path is not valid UTF-8");
  std::wstring out(static_cast<size_t>(n), L'\0');
  MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, text.data(), size, out.data(), n);
  return out;
}

// One wait event per thread for positional I/O, so concurrent reads of an
// overlapped handle each wait for their own completion.
inline HANDLE ThreadEvent() {
  struct Event {
    HANDLE handle = CreateEventW(nullptr, TRUE, FALSE, nullptr);
    ~Event() { if (handle) CloseHandle(handle); }
  };
  thread_local Event event;
  return event.handle;
}

// Positional read or write that leaves no shared file position. Returns false
// with GetLastError() set on failure; a read at end of file transfers 0 bytes.
inline bool TransferAt(bool write, HANDLE file, uint64_t offset, void* data, DWORD size, DWORD* done) {
  OVERLAPPED request{};
  request.Offset = static_cast<DWORD>(offset);
  request.OffsetHigh = static_cast<DWORD>(offset >> 32);
  request.hEvent = ThreadEvent();
  *done = 0;
  if (!request.hEvent) return false;
  const BOOL started = write ? WriteFile(file, data, size, nullptr, &request)
                             : ReadFile(file, data, size, nullptr, &request);
  DWORD error = started ? ERROR_SUCCESS : GetLastError();
  if (started || error == ERROR_IO_PENDING) {
    if (GetOverlappedResult(file, &request, done, TRUE)) return true;
    error = GetLastError();
  }
  if (!write && error == ERROR_HANDLE_EOF) return true;
  SetLastError(error);
  return false;
}

// CPU time of the calling thread, in nanoseconds. GetThreadTimes advances only at
// scheduler ticks (about 15.6 ms), so short tasks would read as zero. The thread's
// cycle count is continuous; its rate is measured once against the performance
// counter, taking the smallest ratio across several short spins so scheduling
// pauses during calibration do not inflate the cached scale.
inline double NanosPerCycle() {
  static const double scale = [] {
    LARGE_INTEGER frequency{};
    if (!QueryPerformanceFrequency(&frequency) || frequency.QuadPart <= 0) return 0.0;
    const LONGLONG span = frequency.QuadPart >= 1000 ? frequency.QuadPart / 1000 : 1;
    const HANDLE thread = GetCurrentThread();
    double best = 0.0;
    for (int sample = 0; sample < 7; ++sample) {
      LARGE_INTEGER start{}, now{};
      ULONG64 first = 0, last = 0;
      QueryPerformanceCounter(&start);
      if (!QueryThreadCycleTime(thread, &first)) continue;
      do QueryPerformanceCounter(&now); while (now.QuadPart - start.QuadPart < span);
      if (!QueryThreadCycleTime(thread, &last) || last <= first || now.QuadPart <= start.QuadPart) continue;
      const double nanos = double(now.QuadPart - start.QuadPart) * 1e9 / double(frequency.QuadPart);
      const double ratio = nanos / double(last - first);
      if (best == 0.0 || ratio < best) best = ratio;
    }
    return best;
  }();
  return scale;
}
inline bool ThreadCpuNanos(uint64_t& nanos) {
  ULONG64 cycles = 0;
  if (!QueryThreadCycleTime(GetCurrentThread(), &cycles)) return false;
  nanos = static_cast<uint64_t>(double(cycles) * NanosPerCycle());
  return true;
}

// Largest single transfer; callers loop over longer spans.
inline DWORD Chunk(size_t bytes) { return static_cast<DWORD>(bytes < (DWORD{1} << 30) ? bytes : DWORD{1} << 30); }
}  // namespace quixote::detail::win32
