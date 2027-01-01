// SPDX-License-Identifier: MIT
#include "host_defaults.h"
#include "made_once.h"
#include "page_heap.h"
#include "quixote/runtime.h"

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <limits>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#ifndef _WIN32
#include <cerrno>
#include <cstdio>
#include <fcntl.h>
#include <unistd.h>
#endif
#ifdef _WIN32
#include <windows.h>
#elif defined(__APPLE__)
#include <mach/mach.h>
#include <sys/sysctl.h>
#elif defined(__linux__)
#include <sched.h>
#endif

namespace quixote::detail {
namespace {

std::string_view Trim(std::string_view text) {
  while (!text.empty() && (text.front() == ' ' || text.front() == '\t' || text.front() == '\r' || text.front() == '\n')) {
    text.remove_prefix(1);
  }
  while (!text.empty() && (text.back() == ' ' || text.back() == '\t' || text.back() == '\r' || text.back() == '\n')) {
    text.remove_suffix(1);
  }
  return text;
}

std::optional<int64_t> ParseSigned(std::string_view text) {
  text = Trim(text);
  if (text.empty()) return std::nullopt;
  int64_t value = 0;
  auto [end, ec] = std::from_chars(text.data(), text.data() + text.size(), value);
  if (ec != std::errc{} || end != text.data() + text.size()) return std::nullopt;
  return value;
}

std::optional<uint64_t> ParseUnsigned(std::string_view text) {
  text = Trim(text);
  if (text.empty()) return std::nullopt;
  uint64_t value = 0;
  auto [end, ec] = std::from_chars(text.data(), text.data() + text.size(), value);
  if (ec != std::errc{} || end != text.data() + text.size()) return std::nullopt;
  return value;
}

std::optional<std::size_t> QuotaToCpus(int64_t quota, int64_t period) {
  if (quota <= 0 || period <= 0) return std::nullopt;
  const uint64_t q = static_cast<uint64_t>(quota);
  const uint64_t p = static_cast<uint64_t>(period);
  const uint64_t cpus = (q / p) + ((q % p) ? 1 : 0);
  const uint64_t clamped = std::max<uint64_t>(1, cpus);
  if (clamped > std::numeric_limits<std::size_t>::max()) return std::nullopt;
  return static_cast<std::size_t>(clamped);
}

std::string UnescapeMountinfoField(std::string_view field) {
  std::string out;
  out.reserve(field.size());
  for (std::size_t i = 0; i < field.size(); ++i) {
    if (field[i] == '\\' && i + 3 < field.size() &&
        field[i + 1] >= '0' && field[i + 1] <= '7' &&
        field[i + 2] >= '0' && field[i + 2] <= '7' &&
        field[i + 3] >= '0' && field[i + 3] <= '7') {
      const unsigned code = static_cast<unsigned>(field[i + 1] - '0') * 64 +
                            static_cast<unsigned>(field[i + 2] - '0') * 8 +
                            static_cast<unsigned>(field[i + 3] - '0');
      out.push_back(static_cast<char>(code));
      i += 3;
    } else {
      out.push_back(field[i]);
    }
  }
  return out;
}

std::string NormalizeCgroupPath(std::string_view raw) {
  std::vector<std::string_view> parts;
  std::size_t pos = 0;
  while (pos < raw.size()) {
    while (pos < raw.size() && raw[pos] == '/') ++pos;
    if (pos >= raw.size()) break;
    const auto slash = raw.find('/', pos);
    const auto seg = slash == std::string_view::npos ? raw.substr(pos) : raw.substr(pos, slash - pos);
    pos = slash == std::string_view::npos ? raw.size() : slash + 1;
    if (seg.empty() || seg == ".") continue;
    parts.push_back(seg);
  }
  if (parts.empty()) return "/";
  std::string out;
  for (const auto seg : parts) {
    out.push_back('/');
    out.append(seg);
  }
  return out;
}

bool HasCsvToken(std::string_view csv, std::string_view needle) {
  while (!csv.empty()) {
    const auto comma = csv.find(',');
    const auto token = comma == std::string_view::npos ? csv : csv.substr(0, comma);
    if (token == needle) return true;
    if (comma == std::string_view::npos) break;
    csv = csv.substr(comma + 1);
  }
  return false;
}

std::optional<std::string> ReadSmallFile(const std::filesystem::path& path) {
#ifdef _WIN32
  std::ifstream input(path);
  if (!input.is_open()) return std::nullopt;
  std::ostringstream buffer;
  buffer << input.rdbuf();
  if (input.bad()) return std::nullopt;
  return buffer.str();
#else
  // A program that the application starts at this moment must not inherit the file, and a stream has no way to say so.
  const struct File {
    int number;
    ~File() { if (number >= 0) ::close(number); }
  } file{::open(path.c_str(), O_RDONLY | O_CLOEXEC)};
  if (file.number < 0) return std::nullopt;
  std::string text;
  char piece[4096];
  ssize_t bytes;
  do {
    bytes = ::read(file.number, piece, sizeof(piece));
    if (bytes > 0) text.append(piece, static_cast<std::size_t>(bytes));
  } while (bytes > 0 || (bytes < 0 && errno == EINTR));
  return bytes < 0 ? std::nullopt : std::optional(std::move(text));
#endif
}

std::vector<std::filesystem::path> BuildCgroupChain(const std::filesystem::path& mount_point, std::string_view rel) {
  std::vector<std::filesystem::path> chain;
  chain.push_back(mount_point);
  std::size_t pos = 0;
  while (pos < rel.size()) {
    while (pos < rel.size() && rel[pos] == '/') ++pos;
    if (pos >= rel.size()) break;
    const auto slash = rel.find('/', pos);
    const auto seg = slash == std::string_view::npos ? rel.substr(pos) : rel.substr(pos, slash - pos);
    pos = slash == std::string_view::npos ? rel.size() : slash + 1;
    if (seg.empty() || seg == ".") continue;
    // Never traverse above mount_point even if a path contains parent segments.
    if (seg == "..") return {};
    chain.push_back(chain.back() / std::filesystem::path(seg));
  }
  return chain;
}

template <class Fn>
void WalkCgroupHierarchy(const std::filesystem::path& mount_point, std::string_view rel, Fn&& visit) {
  const auto chain = BuildCgroupChain(mount_point, rel);
  for (auto it = chain.rbegin(); it != chain.rend(); ++it) {
    visit(*it);
  }
}

std::vector<ResolvedCgroupTarget> ResolveWithFallback(const std::vector<CgroupMount>& mounts,
                                                      bool have_mountinfo,
                                                      std::string_view fallback_mount,
                                                      std::string_view cgroup_path) {
  if (!have_mountinfo) {
    return {ResolvedCgroupTarget{std::string(fallback_mount), NormalizeCgroupPath(cgroup_path)}};
  }
  auto targets = ResolveCgroupMounts(mounts, cgroup_path);
  if (!targets.empty()) return targets;
  // In containers with virtualized /proc/self/cgroup (e.g. "/worker") and
  // host-side mount roots in /proc/self/mountinfo, accept only controller
  // mounts where the container-relative subgroup directory actually exists.
  const std::string normalized = NormalizeCgroupPath(cgroup_path);
  if (normalized != "/") {
    for (const auto& mount : mounts) {
      const auto chain = BuildCgroupChain(mount.mount_point, normalized);
      if (chain.empty()) continue;
      std::error_code ec;
      if (!std::filesystem::is_directory(chain.back(), ec)) continue;
      bool duplicate = false;
      for (const auto& existing : targets) {
        if (existing.mount_point == mount.mount_point && existing.relative_path == normalized) {
          duplicate = true;
          break;
        }
      }
      if (!duplicate) {
        targets.push_back(ResolvedCgroupTarget{mount.mount_point, normalized});
      }
    }
  }
  return targets;
}

#ifdef __linux__
std::vector<std::size_t> AffinityCpus() {
  for (std::size_t max_cpus = 1024; max_cpus <= 65536; max_cpus *= 2) {
    cpu_set_t* set = CPU_ALLOC(max_cpus);
    if (!set) return {};
    const std::size_t size = CPU_ALLOC_SIZE(max_cpus);
    CPU_ZERO_S(size, set);
    const int rc = sched_getaffinity(0, size, set);
    const int err = errno;
    std::vector<std::size_t> cpus;
    for (std::size_t cpu = 0; rc == 0 && cpu < max_cpus; ++cpu) if (CPU_ISSET_S(cpu, size, set)) cpus.push_back(cpu);
    CPU_FREE(set);
    if (rc == 0 || err != EINVAL) return cpus;
  }
  return {};
}

// The bytes of each last cache that some allowed CPU uses.
std::vector<std::size_t> DetectLastCaches() {
  std::vector<std::size_t> caches, covered;
  for (const auto cpu : AffinityCpus()) {
    if (std::ranges::binary_search(covered, cpu)) continue;
    for (const char* index : {"index3", "index2"}) {
      const auto base = "/sys/devices/system/cpu/cpu" + std::to_string(cpu) + "/cache/" + index + "/";
      std::size_t kib = 0;
      std::string shared;
      if (!(std::ifstream(base + "size") >> kib) || !kib || !(std::ifstream(base + "shared_cpu_list") >> shared)) continue;
      const auto cpus = ParseCpuList(shared);
      if (cpus.empty()) continue;
      caches.push_back(kib << 10);
      covered.insert(covered.end(), cpus.begin(), cpus.end());
      std::ranges::sort(covered);
      break;
    }
  }
  return caches;
}

std::optional<std::string> ReadSmallFileAt(int dirfd, const char* path) {
  const struct File {
    int number;
    ~File() { if (number >= 0) ::close(number); }
  } file{::openat(dirfd, path, O_RDONLY | O_CLOEXEC)};
  if (file.number < 0) return std::nullopt;
  std::string text;
  char piece[256];
  ssize_t bytes;
  do {
    bytes = ::read(file.number, piece, sizeof(piece));
    if (bytes > 0) text.append(piece, static_cast<std::size_t>(bytes));
  } while (bytes > 0 || (bytes < 0 && errno == EINTR));
  return bytes < 0 ? std::nullopt : std::optional(std::move(text));
}

struct ProcessCgroups {
  CgroupPaths paths;
  CgroupMounts mounts;
  bool have_mountinfo = false;
  std::optional<std::size_t> cpu_limit;
};

// Read /proc/self/cgroup, /proc/self/mountinfo, and the cgroup CPU limit once per process so
// HostDefaults(), PhysicalCores(), and AvailableMemory() do not each re-parse mountinfo.
const ProcessCgroups& CurrentCgroups() {
  return MadeOnce([] {
    ProcessCgroups out;
    if (auto proc_cgroup = ReadSmallFile("/proc/self/cgroup")) {
      out.paths = ParseProcSelfCgroup(*proc_cgroup);
    }
    if (auto proc_mountinfo = ReadSmallFile("/proc/self/mountinfo")) {
      out.mounts = ParseProcSelfMountinfo(*proc_mountinfo);
      out.have_mountinfo = true;
    }
    out.cpu_limit = ReadCgroupCpuLimit(out.paths, out.mounts, out.have_mountinfo);
    return out;
  });
}
#endif

std::size_t DetectHostCpuThreads(
#ifdef __linux__
    const std::optional<std::size_t>& cgroup_cpu_limit
#endif
) {
  std::size_t cpus = std::thread::hardware_concurrency();
#ifdef __linux__
  if (const auto affinity = AffinityCpus(); !affinity.empty()) cpus = affinity.size();
  if (cgroup_cpu_limit) {
    cpus = cpus ? std::min(cpus, *cgroup_cpu_limit) : *cgroup_cpu_limit;
  }
#endif
  return std::max<std::size_t>(1, cpus);
}

uint64_t DetectHostPhysicalMemory() {
#ifdef _WIN32
  MEMORYSTATUSEX status{};
  status.dwLength = sizeof(status);
  if (GlobalMemoryStatusEx(&status) && status.ullTotalPhys > 0) {
    return static_cast<uint64_t>(status.ullTotalPhys);
  }
  return 0;
#elif defined(__APPLE__)
  uint64_t bytes = 0;
  std::size_t size = sizeof(bytes);
  if (sysctlbyname("hw.memsize", &bytes, &size, nullptr, 0) == 0 && bytes > 0) {
    return bytes;
  }
  return 0;
#else
  const long pages = sysconf(_SC_PHYS_PAGES);
  const long page_size = sysconf(_SC_PAGESIZE);
  if (pages <= 0 || page_size <= 0) return 0;
  const uint64_t p = static_cast<uint64_t>(pages);
  const uint64_t s = static_cast<uint64_t>(page_size);
  if (p > std::numeric_limits<uint64_t>::max() / s) return 0;
  return p * s;
#endif
}

}  // namespace

std::size_t ThreadCacheBytes() {
  return MadeOnce([] {
    uint64_t bytes = 0;
#if defined(__APPLE__)
    // Of the fast cores.
    uint64_t cores = 0;
    std::size_t size = sizeof(bytes), cores_size = sizeof(cores);
    if (sysctlbyname("hw.perflevel0.l2cachesize", &bytes, &size, nullptr, 0) ||
        sysctlbyname("hw.perflevel0.cpusperl2", &cores, &cores_size, nullptr, 0) || !cores) bytes = 0;
    else bytes /= cores;
#elif defined(_SC_LEVEL2_CACHE_SIZE)
    if (const long found = sysconf(_SC_LEVEL2_CACHE_SIZE); found > 0) bytes = static_cast<uint64_t>(found);
#endif
    return bytes ? static_cast<std::size_t>(std::clamp<uint64_t>(bytes, 256 << 10, 4 << 20)) : std::size_t{1} << 20;
  });
}

std::vector<std::size_t> ParseCpuList(std::string_view text) {
  std::vector<std::size_t> cpus;
  while (!text.empty()) {
    const auto comma = text.find(',');
    const auto part = text.substr(0, comma);
    std::size_t first = 0, last = 0;
    auto [end, error] = std::from_chars(part.data(), part.data() + part.size(), first);
    if (error != std::errc()) return {};
    last = first;
    if (end != part.data() + part.size()) {
      if (*end != '-') return {};
      const auto tail = std::from_chars(end + 1, part.data() + part.size(), last);
      if (tail.ec != std::errc() || tail.ptr != part.data() + part.size()) return {};
    }
    if (last < first || last - first > 65536) return {};
    for (auto cpu = first; cpu <= last; ++cpu) cpus.push_back(cpu);
    text = comma == std::string_view::npos ? std::string_view{} : text.substr(comma + 1);
  }
  return cpus;
}

std::size_t LastCacheBytes(std::size_t threads, std::span<const std::size_t> caches) {
  std::size_t all = 0, largest = 0;
  for (const auto bytes : caches) {
    all += bytes;
    largest = std::max(largest, bytes);
  }
  return all ? std::min(largest, all / std::max<std::size_t>(1, threads)) : std::size_t{4} << 20;
}

std::size_t CountCores(std::span<const std::size_t> cpus, const std::function<std::string(std::size_t)>& threads_of_core) {
  if (cpus.empty()) return 0;
  const std::size_t max_cpu = *std::ranges::max_element(cpus);
  if (max_cpu < 65536) {
    std::vector<uint8_t> covered(max_cpu + 1, 0);
    std::size_t cores = 0;
    for (const auto cpu : cpus) {
      if (covered[cpu]) continue;
      const auto threads = ParseCpuList(threads_of_core(cpu));
      if (std::ranges::find(threads, cpu) == threads.end()) return 0;
      ++cores;
      for (const auto sibling : threads)
        if (sibling <= max_cpu) covered[sibling] = 1;
    }
    return cores;
  }
  std::vector<std::size_t> covered;
  std::size_t cores = 0;
  for (const auto cpu : cpus) {
    if (std::ranges::binary_search(covered, cpu)) continue;
    const auto threads = ParseCpuList(threads_of_core(cpu));
    if (std::ranges::find(threads, cpu) == threads.end()) return 0;
    ++cores;
    covered.insert(covered.end(), threads.begin(), threads.end());
    std::ranges::sort(covered);
  }
  return cores;
}

std::atomic<std::size_t>& CoresForTests() {
  static std::atomic<std::size_t> cores{0};
  return cores;
}

#ifdef __linux__
std::size_t CountPhysicalCores(const std::string& sys_cpu_dir, std::span<const std::size_t> cpus,
                               std::optional<std::size_t> cgroup_cpu_limit) {
  if (cpus.empty()) return 0;
  const struct Dir {
    int fd;
    ~Dir() { if (fd >= 0) ::close(fd); }
  } sys_cpu{::open(sys_cpu_dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC)};
  if (sys_cpu.fd < 0) return 0;
  const auto smt = ReadSmallFileAt(sys_cpu.fd, "smt/active");
  const bool alone = smt && Trim(*smt) == "0";
  const auto threads_of_core = [&](std::size_t cpu) -> std::string {
    char rel[64];
    std::snprintf(rel, sizeof(rel), "cpu%zu/topology/thread_siblings_list", cpu);
    auto text = ReadSmallFileAt(sys_cpu.fd, rel);
    return text ? std::string(Trim(*text)) : std::string();
  };
  const std::size_t cores = alone ? cpus.size() : CountCores(cpus, threads_of_core);
  return cgroup_cpu_limit ? std::min(cores, *cgroup_cpu_limit) : cores;
}
#endif

std::size_t PhysicalCores() {
  if (const auto cores = CoresForTests().load(std::memory_order_relaxed)) return cores;
  return MadeOnce([]() -> std::size_t {
#ifdef __linux__
    // Where each core has one thread, one small file says so. Else it takes one for each core via openat.
    return CountPhysicalCores("/sys/devices/system/cpu", AffinityCpus(), CurrentCgroups().cpu_limit);
#elif defined(__APPLE__)
    uint32_t cores = 0;
    std::size_t size = sizeof(cores);
    return sysctlbyname("hw.physicalcpu", &cores, &size, nullptr, 0) ? 0 : cores;
#else
    return 0;
#endif
  });
}

std::size_t LastCacheBytes(std::size_t threads) {
  return LastCacheBytes(threads, MadeOnce([] {
#ifdef __linux__
    return DetectLastCaches();
#else
    std::vector<std::size_t> found;
#ifdef __APPLE__
    // Fast cores first, then the others. Each cluster shares an L2 cache.
    for (const std::string level : {"hw.perflevel0.", "hw.perflevel1."}) {
      uint64_t bytes = 0, sharing = 0, cores = 0;
      std::size_t bytes_size = sizeof(bytes), sharing_size = sizeof(sharing), cores_size = sizeof(cores);
      if (sysctlbyname((level + "l2cachesize").c_str(), &bytes, &bytes_size, nullptr, 0) ||
          sysctlbyname((level + "cpusperl2").c_str(), &sharing, &sharing_size, nullptr, 0) ||
          sysctlbyname((level + "physicalcpu").c_str(), &cores, &cores_size, nullptr, 0) || !sharing) break;
      found.insert(found.end(), static_cast<std::size_t>(cores / sharing), static_cast<std::size_t>(bytes));
    }
#endif
    return found;
#endif
  }));
}

CgroupPaths ParseProcSelfCgroup(std::string_view content) {
  CgroupPaths out;
  while (!content.empty()) {
    const auto newline = content.find('\n');
    auto line = newline == std::string_view::npos ? content : content.substr(0, newline);
    content = newline == std::string_view::npos ? std::string_view{} : content.substr(newline + 1);
    if (!line.empty() && line.back() == '\r') line.remove_suffix(1);
    const auto first = line.find(':');
    if (first == std::string_view::npos) continue;
    const auto second = line.find(':', first + 1);
    if (second == std::string_view::npos) continue;
    const auto id = line.substr(0, first);
    const auto controllers = line.substr(first + 1, second - first - 1);
    const auto path = std::string(line.substr(second + 1));
    if (id == "0" && controllers.empty()) {
      out.v2 = path;
      continue;
    }
    if (HasCsvToken(controllers, "cpu")) out.v1_cpu = path;
    if (HasCsvToken(controllers, "memory")) out.v1_memory = path;
  }
  return out;
}

CgroupMounts ParseProcSelfMountinfo(std::string_view content) {
  CgroupMounts out;
  while (!content.empty()) {
    const auto newline = content.find('\n');
    auto line = newline == std::string_view::npos ? content : content.substr(0, newline);
    content = newline == std::string_view::npos ? std::string_view{} : content.substr(newline + 1);
    if (!line.empty() && line.back() == '\r') line.remove_suffix(1);
    if (line.find("cgroup") == std::string_view::npos) continue;
    std::vector<std::string_view> tokens;
    std::size_t pos = 0;
    while (pos < line.size()) {
      while (pos < line.size() && (line[pos] == ' ' || line[pos] == '\t')) ++pos;
      if (pos >= line.size()) break;
      const auto end = line.find_first_of(" \t", pos);
      tokens.push_back(end == std::string_view::npos ? line.substr(pos) : line.substr(pos, end - pos));
      pos = end == std::string_view::npos ? line.size() : end + 1;
    }
    std::size_t sep = 0;
    while (sep < tokens.size() && tokens[sep] != "-") ++sep;
    if (sep < 6 || sep + 3 >= tokens.size()) continue;
    const auto fstype = tokens[sep + 1];
    if (fstype != "cgroup" && fstype != "cgroup2") continue;
    CgroupMount mount{UnescapeMountinfoField(tokens[3]), UnescapeMountinfoField(tokens[4])};
    if (fstype == "cgroup2") {
      out.v2.push_back(std::move(mount));
      continue;
    }
    const auto super_opts = tokens[sep + 3];
    if (HasCsvToken(super_opts, "cpu")) out.v1_cpu.push_back(mount);
    if (HasCsvToken(super_opts, "memory")) out.v1_memory.push_back(std::move(mount));
  }
  return out;
}

std::optional<std::string> TranslateCgroupPath(std::string_view mount_root, std::string_view cgroup_path) {
  const std::string root = NormalizeCgroupPath(mount_root);
  const std::string group = NormalizeCgroupPath(cgroup_path);
  if (root == "/") return group;
  if (group == root) return std::string("/");
  if (group.size() > root.size() && group.starts_with(root) && group[root.size()] == '/') {
    return group.substr(root.size());
  }
  return std::nullopt;
}

std::vector<ResolvedCgroupTarget> ResolveCgroupMounts(const std::vector<CgroupMount>& mounts,
                                                      std::string_view cgroup_path) {
  std::vector<ResolvedCgroupTarget> out;
  auto add_unique = [&](std::string mount_point, std::string relative_path) {
    for (const auto& existing : out) {
      if (existing.mount_point == mount_point && existing.relative_path == relative_path) return;
    }
    out.push_back(ResolvedCgroupTarget{std::move(mount_point), std::move(relative_path)});
  };
  for (const auto& mount : mounts) {
    if (auto translated = TranslateCgroupPath(mount.root, cgroup_path)) {
      add_unique(mount.mount_point, std::move(*translated));
    }
  }
  // A virtualized cgroup namespace can report "/" while mountinfo still lists a
  // host-side mount root; check all mounted controller roots in that case.
  if (out.empty() && NormalizeCgroupPath(cgroup_path) == "/") {
    for (const auto& mount : mounts) {
      add_unique(mount.mount_point, "/");
    }
  }
  return out;
}

std::optional<std::size_t> ReadCgroupCpuLimit(const CgroupPaths& paths, const CgroupMounts& mounts,
                                              bool have_mountinfo) {
  std::optional<std::size_t> limit;
  auto apply = [&](std::optional<std::size_t> candidate) {
    if (!candidate) return;
    limit = limit ? std::min(*limit, *candidate) : candidate;
  };
  if (paths.v2) {
    for (const auto& target : ResolveWithFallback(mounts.v2, have_mountinfo, "/sys/fs/cgroup", *paths.v2)) {
      WalkCgroupHierarchy(target.mount_point, target.relative_path, [&](const std::filesystem::path& dir) {
        if (auto content = ReadSmallFile(dir / "cpu.max")) apply(ParseCgroupV2CpuMax(*content));
      });
    }
  }
  if (paths.v1_cpu) {
    for (const auto& target : ResolveWithFallback(mounts.v1_cpu, have_mountinfo, "/sys/fs/cgroup/cpu", *paths.v1_cpu)) {
      WalkCgroupHierarchy(target.mount_point, target.relative_path, [&](const std::filesystem::path& dir) {
        auto quota = ReadSmallFile(dir / "cpu.cfs_quota_us");
        auto period = ReadSmallFile(dir / "cpu.cfs_period_us");
        if (quota && period) apply(ParseCgroupV1CpuQuota(*quota, *period));
      });
    }
  }
  return limit;
}

std::optional<uint64_t> ReadCgroupMemoryLimit(const CgroupPaths& paths, const CgroupMounts& mounts,
                                              bool have_mountinfo, uint64_t host_bytes) {
  std::optional<uint64_t> limit;
  auto apply = [&](std::optional<uint64_t> candidate) {
    if (!candidate) return;
    limit = limit ? std::min(*limit, *candidate) : candidate;
  };
  if (paths.v2) {
    for (const auto& target : ResolveWithFallback(mounts.v2, have_mountinfo, "/sys/fs/cgroup", *paths.v2)) {
      WalkCgroupHierarchy(target.mount_point, target.relative_path, [&](const std::filesystem::path& dir) {
        if (auto content = ReadSmallFile(dir / "memory.max")) apply(ParseCgroupMemoryMax(*content, host_bytes));
      });
    }
  }
  if (paths.v1_memory) {
    for (const auto& target : ResolveWithFallback(mounts.v1_memory, have_mountinfo, "/sys/fs/cgroup/memory", *paths.v1_memory)) {
      WalkCgroupHierarchy(target.mount_point, target.relative_path, [&](const std::filesystem::path& dir) {
        if (auto content = ReadSmallFile(dir / "memory.limit_in_bytes")) {
          apply(ParseCgroupMemoryMax(*content, host_bytes));
        }
      });
    }
  }
  return limit;
}

std::optional<std::size_t> ParseCgroupV2CpuMax(std::string_view content) {
  content = Trim(content);
  const auto space = content.find_first_of(" \t");
  if (space == std::string_view::npos) return std::nullopt;
  const auto quota_str = content.substr(0, space);
  if (quota_str == "max") return std::nullopt;
  const auto quota = ParseSigned(quota_str);
  const auto period = ParseSigned(content.substr(space + 1));
  if (!quota || !period) return std::nullopt;
  return QuotaToCpus(*quota, *period);
}

std::optional<std::size_t> ParseCgroupV1CpuQuota(std::string_view quota_text, std::string_view period_text) {
  const auto quota = ParseSigned(quota_text);
  const auto period = ParseSigned(period_text);
  if (!quota || !period) return std::nullopt;
  return QuotaToCpus(*quota, *period);
}

std::optional<uint64_t> ParseCgroupMemoryMax(std::string_view content, uint64_t host_bytes) {
  content = Trim(content);
  if (content.empty() || content == "max") return std::nullopt;
  const auto value = ParseUnsigned(content);
  if (!value || *value == 0) return std::nullopt;
  // cgroup v1 signals "unlimited" with huge page-aligned sentinels near INT64_MAX.
  constexpr uint64_t kUnlimitedSentinel = uint64_t{1} << 60;
  if (*value >= kUnlimitedSentinel) return std::nullopt;
  if (host_bytes > 0 && *value >= host_bytes) return std::nullopt;
  return *value;
}

std::optional<uint64_t> ParseMemAvailable(std::string_view meminfo) {
  constexpr std::string_view name = "MemAvailable:";
  const auto at = meminfo.find(name);
  if (at == std::string_view::npos || (at && meminfo[at - 1] != '\n')) return std::nullopt;
  auto line = meminfo.substr(at + name.size());
  line = Trim(line.substr(0, line.find('\n')));
  if (!line.ends_with(" kB")) return std::nullopt;
  const auto kib = ParseUnsigned(Trim(line.substr(0, line.size() - 3)));
  if (!kib || *kib > UINT64_MAX >> 10) return std::nullopt;
  return *kib << 10;
}

std::optional<uint64_t> LeftInContainer(uint64_t limit, std::string_view usage, std::string_view stat, std::initializer_list<std::string_view> reclaimable) {
  const auto used = ParseUnsigned(Trim(usage));
  if (!used) return std::nullopt;
  uint64_t files = 0;
  for (auto rest = stat; !rest.empty();) {
    const auto end = rest.find('\n');
    const auto line = rest.substr(0, end);
    for (const auto name : reclaimable)
      if (line.starts_with(name) && line.substr(name.size()).starts_with(' ')) files += ParseUnsigned(Trim(line.substr(name.size()))).value_or(0);
    rest = end == std::string_view::npos ? std::string_view{} : rest.substr(end + 1);
  }
  const auto kept = *used - std::min(*used, files);
  return limit - std::min(limit, kept);
}

std::atomic<std::optional<uint64_t> (*)() noexcept>& AvailableMemoryForTests() {
  static std::atomic<std::optional<uint64_t> (*)() noexcept> source{nullptr};
  return source;
}

#ifdef __linux__
namespace {
// The groups of this process that can have a limit, with those around them.
struct MemoryGroup { std::filesystem::path dir; bool v2; };
std::vector<MemoryGroup> MemoryGroups() {
  std::vector<MemoryGroup> groups;
  const auto& cgroups = CurrentCgroups();
  const auto add = [&](const std::vector<CgroupMount>& found, const char* usual, const std::string& path, bool v2) {
    for (const auto& target : ResolveWithFallback(found, cgroups.have_mountinfo, usual, path))
      WalkCgroupHierarchy(target.mount_point, target.relative_path, [&](const std::filesystem::path& dir) { groups.push_back({dir, v2}); });
  };
  if (cgroups.paths.v2) add(cgroups.mounts.v2, "/sys/fs/cgroup", *cgroups.paths.v2, true);
  if (cgroups.paths.v1_memory) add(cgroups.mounts.v1_memory, "/sys/fs/cgroup/memory", *cgroups.paths.v1_memory, false);
  return groups;
}
}  // namespace
#endif

std::optional<uint64_t> AvailableMemory([[maybe_unused]] FilePages free) noexcept try {
  if (const auto ask = AvailableMemoryForTests().load(std::memory_order_relaxed)) return ask();
#ifdef __linux__
  const auto meminfo = ReadSmallFile("/proc/meminfo");
  auto available = meminfo ? ParseMemAvailable(*meminfo) : std::nullopt;
  if (!available) return std::nullopt;
  for (const auto& [dir, v2] : MadeOnce([] { return MemoryGroups(); })) {
    const auto limit = ReadSmallFile(dir / (v2 ? "memory.max" : "memory.limit_in_bytes"));
    const auto bytes = limit ? ParseCgroupMemoryMax(*limit, 0) : std::nullopt;
    if (!bytes) continue;
    const auto usage = ReadSmallFile(dir / (v2 ? "memory.current" : "memory.usage_in_bytes")), stat = ReadSmallFile(dir / "memory.stat");
    const std::string_view idle = v2 ? "inactive_file" : "total_inactive_file", active = v2 ? "active_file" : "total_active_file";
    const auto text = stat ? *stat : std::string();
    const auto left = !usage ? std::nullopt : free == FilePages::All ? LeftInContainer(*bytes, *usage, text, {idle, active}) : LeftInContainer(*bytes, *usage, text, {idle});
    if (!left) return std::nullopt;
    available = std::min(*available, *left);
  }
  return available;
#elif defined(_WIN32)
  MEMORYSTATUSEX status{};
  status.dwLength = sizeof(status);
  if (!GlobalMemoryStatusEx(&status) || !status.ullTotalPhys) return std::nullopt;
  return static_cast<uint64_t>(status.ullAvailPhys);
#elif defined(__APPLE__)
  vm_statistics64_data_t pages{};
  mach_msg_type_number_t count = HOST_VM_INFO64_COUNT;
  const auto host = mach_host_self();
  const auto result = host_statistics64(host, HOST_VM_INFO64, reinterpret_cast<host_info64_t>(&pages), &count);
  mach_port_deallocate(mach_task_self(), host);
  if (result != KERN_SUCCESS) return std::nullopt;
  return (uint64_t{pages.free_count} + pages.inactive_count) * vm_kernel_page_size;
#else
  return std::nullopt;
#endif
} catch (...) {
  return std::nullopt;
}

uint64_t DefaultLimitInContainer(uint64_t bytes) noexcept {
  constexpr uint64_t kUncounted = 96 << 20;
  return std::max(std::min(bytes / 10 * 8, bytes - std::min(bytes, kUncounted)), bytes / 2);
}

}  // namespace quixote::detail

namespace quixote {

std::size_t RuntimeOptions::DefaultIoThreads(std::size_t cpu_threads) noexcept {
  return std::clamp<std::size_t>(cpu_threads, 1, 8);
}

uint64_t RuntimeOptions::DefaultQueryMemoryLimit(uint64_t runtime_memory_limit) noexcept {
  return std::max<uint64_t>(1, runtime_memory_limit / 4);
}

uint64_t RuntimeOptions::DefaultKeptMemoryLimit(uint64_t runtime_memory_limit) noexcept {
  return detail::PageHeap::DefaultCap(runtime_memory_limit);
}

RuntimeOptions RuntimeOptions::HostDefaults() {
  constexpr uint64_t kFallbackMemoryLimit = 512ULL * 1024 * 1024;
  RuntimeOptions options;
#ifdef __linux__
  const auto& cgroups = detail::CurrentCgroups();
  options.cpu_threads = detail::DetectHostCpuThreads(cgroups.cpu_limit);
#else
  options.cpu_threads = detail::DetectHostCpuThreads();
#endif
  options.io_threads = DefaultIoThreads(options.cpu_threads);

  const uint64_t host_memory = detail::DetectHostPhysicalMemory();
  uint64_t limit = host_memory / 10 * 8;
#ifdef __linux__
  // It is less than the memory of the host.
  if (const auto container = detail::ReadCgroupMemoryLimit(cgroups.paths, cgroups.mounts, cgroups.have_mountinfo, host_memory))
    limit = detail::DefaultLimitInContainer(*container);
#endif
  options.memory_limit = limit ? limit : kFallbackMemoryLimit;
  return options;
}

}  // namespace quixote
