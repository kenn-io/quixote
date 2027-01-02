// SPDX-License-Identifier: MIT
#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <initializer_list>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace quixote::detail {

struct CgroupPaths {
  std::optional<std::string> v2;
  std::optional<std::string> v1_cpu;
  std::optional<std::string> v1_memory;
};

struct CgroupMount {
  std::string root;
  std::string mount_point;
};

struct CgroupMounts {
  std::vector<CgroupMount> v2;
  std::vector<CgroupMount> v1_cpu;
  std::vector<CgroupMount> v1_memory;
};

struct ResolvedCgroupTarget {
  std::string mount_point;
  std::string relative_path;
};

// Pure parsers and resolvers kept internal and exposed to unit tests.
CgroupPaths ParseProcSelfCgroup(std::string_view content);
CgroupMounts ParseProcSelfMountinfo(std::string_view content);
std::optional<std::string> TranslateCgroupPath(std::string_view mount_root, std::string_view cgroup_path);
std::vector<ResolvedCgroupTarget> ResolveCgroupMounts(const std::vector<CgroupMount>& mounts,
                                                      std::string_view cgroup_path);
std::optional<std::size_t> ReadCgroupCpuLimit(const CgroupPaths& paths, const CgroupMounts& mounts,
                                              bool have_mountinfo);
std::optional<uint64_t> ReadCgroupMemoryLimit(const CgroupPaths& paths, const CgroupMounts& mounts,
                                              bool have_mountinfo, uint64_t host_bytes);
std::optional<std::size_t> ParseCgroupV2CpuMax(std::string_view content);
std::optional<std::size_t> ParseCgroupV1CpuQuota(std::string_view quota_text, std::string_view period_text);
std::optional<uint64_t> ParseCgroupMemoryMax(std::string_view content, uint64_t host_bytes);
// What a runtime may use by default in a container with `bytes` for all of its processes: 80%. But some of what a process
// needs is counted nowhere, such as the memory of Python itself. So it leaves 96 MiB, or half of a very small container.
uint64_t DefaultLimitInContainer(uint64_t bytes) noexcept;

// How much memory this process could take now without that the system has to push out what others use: that of the machine, or
// less in a container. What files take only to be read faster again counts as free. Nothing if the system does not say, and
// then nobody may take more on account of it. It reads a few small files, so it takes some ten microseconds.
//
// The system can also push out the pages of files that somebody has read again lately. For the whole machine it counts them as free. In
// a container they are free only with FilePages::All: a query that wants more memory must not count on them, because then others read
// their files again. But if they counted as used, a container that reads its files again and again would look full all the time.
enum class FilePages : uint8_t { Idle, All };
std::optional<uint64_t> AvailableMemory(FilePages free = FilePages::Idle) noexcept;
// A test answers in place of the system. Null for the system itself.
std::atomic<std::optional<uint64_t> (*)() noexcept>& AvailableMemoryForTests();
std::optional<uint64_t> ParseMemAvailable(std::string_view meminfo);
// What is left in a container of this limit, or nothing without a limit or if one of the texts makes no sense. The lines of `stat` with
// these names have the bytes of files that do not count as used.
std::optional<uint64_t> LeftInContainer(uint64_t limit, std::string_view usage, std::string_view stat, std::initializer_list<std::string_view> reclaimable);

// What a thread has of the fastest cache that is large enough for data: the L2 cache of its core, or its part of one that
// several cores share. 1 MiB if the system does not say.
std::size_t ThreadCacheBytes();

// What each of `threads` threads has of the last caches before memory, if the system spreads the threads evenly over the
// cores that this process may use: their part of all such caches, but no more than one whole cache. 4 MiB if the system
// does not say.
std::size_t LastCacheBytes(std::size_t threads);
// How many cores the process may use, or fewer if its container has less time than that. 0 if the system does not say.
std::size_t PhysicalCores();
// A test answers in place of the system. 0 for the system itself.
std::atomic<std::size_t>& CoresForTests();
// The cores that these CPUs are threads of, if the function gives a list with all threads of the core of a CPU. 0 if one makes no sense.
std::size_t CountCores(std::span<const std::size_t> cpus, const std::function<std::string(std::size_t)>& threads_of_core);
#ifdef __linux__
// Linux physical-core count from a sysfs CPU directory (e.g. /sys/devices/system/cpu), bounded by cgroup_cpu_limit.
std::size_t CountPhysicalCores(const std::string& sys_cpu_dir, std::span<const std::size_t> cpus,
                               std::optional<std::size_t> cgroup_cpu_limit);
#endif
std::size_t LastCacheBytes(std::size_t threads, std::span<const std::size_t> caches);
// The CPUs of a list as Linux writes it, such as "0-3,8". Empty if it is not one.
std::vector<std::size_t> ParseCpuList(std::string_view text);

}  // namespace quixote::detail
