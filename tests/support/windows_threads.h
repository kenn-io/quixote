// SPDX-License-Identifier: MIT
// What the threads of this process do on Windows, and where they are. Include only on Windows.
#pragma once
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#include <winternl.h>
#include <dbghelp.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <string>
#include <vector>
#pragma comment(lib, "dbghelp.lib")

struct WindowsThread {
  DWORD id;
  ULONG switches;       // How often it has got a processor.
  ULONG state, reason;  // What it does, and if it waits, for what. The numbers of KTHREAD_STATE and KWAIT_REASON.
  static constexpr ULONG kEnded = 4, kWaits = 5, kWaitsForGate = 8;
  // A worker of the pool that Windows itself keeps in each process, with nothing to do. On some machines one of them wakes every second.
  // Nothing here waits for a queue like that.
  bool IdlesInPool() const noexcept { return state == kWaits && reason == 15; }
  // Whether it runs, waits for a processor, or for the system: for the disk or for a page of memory.
  bool Wants() const noexcept {
    if (state == kEnded) return false;  // Nobody has joined it yet.
    return (state != kWaits && state != kWaitsForGate) || reason <= 2 || (reason >= 7 && reason <= 9);
  }
};

// No documented call says whether a thread waits. This one is as old as Windows NT, and its structures are in the SDK, where the fields
// that count here are called reserved. It lists the threads of all processes, which takes some milliseconds. Nothing if it fails.
inline std::optional<std::vector<WindowsThread>> WindowsThreads() {
  using Query = NTSTATUS(NTAPI*)(SYSTEM_INFORMATION_CLASS, PVOID, ULONG, PULONG);
  static const auto query = reinterpret_cast<Query>(reinterpret_cast<void*>(GetProcAddress(GetModuleHandleW(L"ntdll.dll"), "NtQuerySystemInformation")));
  if (!query) return {};
  std::vector<std::max_align_t> buffer((1 << 20) / sizeof(std::max_align_t));
  const auto bytes = [&] { return static_cast<ULONG>(buffer.size() * sizeof(std::max_align_t)); };
  ULONG needed = 0;
  NTSTATUS status;
  constexpr auto kTooSmall = static_cast<NTSTATUS>(0xC0000004L);
  while ((status = query(SystemProcessInformation, buffer.data(), bytes(), &needed)) == kTooSmall) buffer.resize(buffer.size() * 2);
  if (status < 0) return {};
  const auto* at = reinterpret_cast<const std::byte*>(buffer.data());
  while (true) {
    const auto* process = reinterpret_cast<const SYSTEM_PROCESS_INFORMATION*>(at);
    if (reinterpret_cast<uintptr_t>(process->UniqueProcessId) != GetCurrentProcessId()) {
      if (!process->NextEntryOffset) return {};
      at += process->NextEntryOffset;
      continue;
    }
    std::vector<WindowsThread> threads;
    const auto* first = reinterpret_cast<const SYSTEM_THREAD_INFORMATION*>(process + 1);
    for (const auto* thread = first; thread != first + process->NumberOfThreads; ++thread)
      threads.push_back({static_cast<DWORD>(reinterpret_cast<uintptr_t>(thread->ClientId.UniqueThread)), thread->Reserved3, thread->ThreadState, thread->WaitReason});
    return threads;
  }
}

// The stacks of all other threads, with the names of the functions if the program was linked with -debug. Without debug information in the
// objects, a function that only one file knows has no name there. Then this prints the one before it, and how far behind its start the
// address is: several thousand bytes can be another function.
inline std::string WindowsStacks() {
  const auto process = GetCurrentProcess();
  SymSetOptions(SYMOPT_LOAD_LINES | SYMOPT_UNDNAME);
  SymInitialize(process, nullptr, TRUE);
  std::string out;
  for (const auto& thread : WindowsThreads().value_or(std::vector<WindowsThread>{})) {
    if (thread.id == GetCurrentThreadId()) continue;
    const auto handle = OpenThread(THREAD_SUSPEND_RESUME | THREAD_GET_CONTEXT | THREAD_QUERY_LIMITED_INFORMATION, FALSE, thread.id);
    if (!handle) continue;
    if (GetProcessIdOfThread(handle) != GetCurrentProcessId()) {  // The thread has ended, and another program has its number now.
      CloseHandle(handle);
      continue;
    }
    std::array<DWORD64, 64> frames;
    std::size_t count = 0;
    // While it stands still it can hold a lock of the heap. So nothing here may ask for memory.
    if (SuspendThread(handle) != static_cast<DWORD>(-1)) {
      CONTEXT context{};
      context.ContextFlags = CONTEXT_FULL;
      if (GetThreadContext(handle, &context)) {
#if defined(_M_ARM64)
        auto& at = context.Pc;
#else
        auto& at = context.Rip;
#endif
        while (count < frames.size() && at) {
          frames[count++] = at;
          DWORD64 base = 0, frame = 0;
          void* data = nullptr;
          if (const auto function = RtlLookupFunctionEntry(at, &base, nullptr)) {
            RtlVirtualUnwind(UNW_FLAG_NHANDLER, base, at, function, &context, &data, &frame, nullptr);
          } else {  // It has changed nothing on the stack, so the address to return to is where the call has put it.
#if defined(_M_ARM64)
            at = context.Lr;
#else
            at = *reinterpret_cast<const DWORD64*>(context.Rsp);
            context.Rsp += sizeof(DWORD64);
#endif
          }
        }
      }
      ResumeThread(handle);
    }
    CloseHandle(handle);
    out += "thread " + std::to_string(thread.id) + ", state " + std::to_string(thread.state) + ", waits for " + std::to_string(thread.reason) + "\n";
    for (std::size_t i = 0; i < count; ++i) {
      alignas(SYMBOL_INFO) std::array<std::byte, sizeof(SYMBOL_INFO) + 1024> space{};
      auto* symbol = reinterpret_cast<SYMBOL_INFO*>(space.data());
      symbol->SizeOfStruct = sizeof(SYMBOL_INFO);
      symbol->MaxNameLen = 1000;
      const auto address = frames[i] - (i > 0);  // That of the call, and not of what comes after it.
      DWORD64 offset = 0;
      DWORD column = 0;
      IMAGEHLP_LINE64 line{};
      line.SizeOfStruct = sizeof(line);
      out += "  " + (SymFromAddr(process, address, &offset, symbol) ? symbol->Name + (" + " + std::to_string(offset)) : std::to_string(address));
      if (SymGetLineFromAddr64(process, address, &column, &line)) out += std::string(" at ") + line.FileName + ":" + std::to_string(line.LineNumber);
      out += "\n";
    }
  }
  SymCleanup(process);
  return out;
}
