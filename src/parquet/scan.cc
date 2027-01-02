// SPDX-License-Identifier: MIT
#include "profile.h"
#include "parquet/write.h"
#include "quixote/parquet.h"
#include "sql/catalog.h"
#include "active_statement.h"
#include "batch.h"
#include "cancel_token.h"
#include "file.h"
#include "file_error.h"
#include "path_text.h"
#include "column.h"
#include "common_columns.h"
#include "folder_columns.h"
#include "compression.h"
#include "made_once.h"
#include "made_up_column.h"
#include "kernels_output.h"
#include "nested_reader.h"
#include "open_files.h"
#include "utf8.h"
#include "file_metadata.h"
#include "bloom_filter.h"
#include "hidden_rows.h"
#include "range_selection.h"
#include "runtime_filter.h"
#include "selected_rows.h"
#include "table_columns.h"
#include "simd_filter.h"
#include "topk_cutoff.h"
#include <bit>
#include <cmath>
#include <filesystem>
#include "pipeline.h"
#include "query.h"
#include "quixote/error.h"
#define ZSTD_STATIC_LINKING_ONLY
#include <zstd.h>
#include <array>
#include <cassert>
#include <cerrno>
#include <cstring>
#include <chrono>
#include <deque>
#include <functional>
#include <map>
#include <mutex>
#include <numeric>
#include <unordered_set>
#if defined(_WIN32)
#include "win32.h"
#else
#include <fcntl.h>
#include <sys/stat.h>
#if defined(__APPLE__)
#include <sys/mman.h>
#include <sys/mount.h>
#endif
#if defined(__linux__)
#include <charconv>
#include <cstdio>
#include <sys/sysmacros.h>
#endif
#include <sys/uio.h>
#include <unistd.h>
#endif

namespace quixote::detail::parquet_scan {
namespace {
[[noreturn]] void FileChanged(std::string_view path) {
  throw FileError(std::errc::io_error, "Parquet file changed since planning", std::string(path));
}
[[noreturn]] void FileTruncated(const std::string& path) {
  throw FileError(std::errc::io_error, "Parquet file truncated during read", path);
}

#if defined(_WIN32)
[[noreturn]] void IOError(const std::string& path, DWORD error = GetLastError()) {
  throw FileError({static_cast<int>(error), std::system_category()}, path);
}

class LocalFile final : public VectoredFile {
 public:
  struct Version {
    uint64_t volume;
    uint64_t index;
    int64_t size;
    int64_t written, changed;
    bool operator==(const Version&) const = default;
  };
  const Version& version() const { return version_; }

  explicit LocalFile(const std::string& path, bool = true) : path_(path) {
    // Overlapped reads take explicit offsets, so concurrent readers share no file position.
    file_ = CreateFileW(win32::Widen(path).c_str(), GENERIC_READ,
                        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, OPEN_EXISTING,
                        FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OVERLAPPED, nullptr);
    if (file_ == INVALID_HANDLE_VALUE) IOError(path);
    if (!Describe(version_)) {
      const auto error = GetLastError(); CloseHandle(file_); IOError(path, error);
    }
    size_ = version_.size;
  }
  bool SameFile(const LocalFile& other) const {
    return version_.volume == other.version_.volume &&
        version_.index == other.version_.index;
  }
  bool Unchanged() const {
    Version current;
    return Describe(current) && current.changed == version_.changed;
  }
  static Version VersionAt(const std::string& path) { return LocalFile(path).version(); }
  // A file that changed less than two seconds before `now` could change again without a new
  // time, because some file systems count in steps. FAT has no time of change.
  static bool Settled(const Version& version, std::chrono::system_clock::time_point now) {
    using Ticks = std::chrono::duration<int64_t, std::ratio<1, 10'000'000>>;  // Of a FILETIME, since 1601.
    const auto ticks = std::chrono::duration_cast<Ticks>(now.time_since_epoch()).count() + 116'444'736'000'000'000;
    return std::max(version.written, version.changed) <= ticks - 2 * 10'000'000;
  }
  bool SameContent() const override {
    Version current;
    return Describe(current) && current.size == version_.size && current.written == version_.written;
  }
  ~LocalFile() override { CloseHandle(file_); }
  int64_t size() const override { return size_; }
  std::string_view path() const override { return path_; }
  static constexpr bool kCanPrepare = false;
  void Prepare(int64_t, int64_t) const noexcept override {}
  bool CanReadAvailable() const noexcept override { return false; }
  std::size_t ReadAvailable(int64_t, std::span<std::byte>) const override { return 0; }
  void Read(int64_t offset, std::span<std::byte> bytes) const override {
    while (!bytes.empty()) {
      ProfileScope io(ProfileScope::Current(), "ParquetScan.IO", ProfilePhase::Read);
      DWORD got;
      if (!win32::TransferAt(false, file_, offset, bytes.data(), win32::Chunk(bytes.size()), &got)) IOError(path_);
      if (got == 0) FileTruncated(path_);
      io.bytes = got;
      offset += got;
      bytes = bytes.subspan(got);
    }
  }
  void ReadPair(int64_t offset, std::span<std::byte> first, size_t gap,
                std::span<std::byte> second) const override {
    Read(offset, first);
    Read(offset + first.size() + gap, second);
  }
 private:
  bool Describe(Version& version) const {
    BY_HANDLE_FILE_INFORMATION info;
    FILE_BASIC_INFO basic;
    if (!GetFileInformationByHandle(file_, &info) ||
        !GetFileInformationByHandleEx(file_, FileBasicInfo, &basic, sizeof(basic))) return false;
    version = {info.dwVolumeSerialNumber, (uint64_t(info.nFileIndexHigh) << 32) | info.nFileIndexLow,
               static_cast<int64_t>((uint64_t(info.nFileSizeHigh) << 32) | info.nFileSizeLow),
               basic.LastWriteTime.QuadPart, basic.ChangeTime.QuadPart};
    return true;
  }
  Version version_;
  HANDLE file_;
  std::string path_;
  int64_t size_;
};
#else
[[noreturn]] void IOError(const std::string& path, int error = errno) { throw FileError({error, std::generic_category()}, path); }

class LocalFile final : public VectoredFile {
 public:
  struct Version {
    dev_t device;
    ino_t inode;
    int64_t size;
    std::pair<time_t, long> written, changed;
    bool operator==(const Version&) const = default;
  };
  const Version& version() const { return version_; }

  // Without `wait`, it fails or goes on where opening would wait, such as for the writer of a named pipe.
  explicit LocalFile(const std::string& path, bool wait = true) : path_(path) {
    fd_ = Open(path, wait, version_, regular_);
    size_ = version_.size;
  }
  // From here on many threads and queries can read it, and it can be closed while nobody does.
  void Share() {
    shared_.emplace(fd_, [this] {
      LocalFile again(path_, false);
      CheckAgain(again);
      return std::exchange(again.fd_, -1);
    });
    fd_ = -1;  // Only now, so that somebody closes it if that fails.
  }
  // The end of the file as a plan knows it, for CheckAgain(). The file does not keep it: it belongs to the query, which has it while it reads.
  void Knows(const std::shared_ptr<const FooterColumns>& footer) {
    std::lock_guard lock(footers_mutex_);
    std::erase_if(footers_, [](const auto& known) { return known.expired(); });
    if (std::ranges::none_of(footers_, [&](const auto& known) { return !known.owner_before(footer) && !footer.owner_before(known); })) footers_.push_back(footer);
  }
  bool SameFile(const LocalFile& other) const {
    return regular_ && other.regular_ && version_.device == other.version_.device &&
        version_.inode == other.version_.inode;
  }
  bool Unchanged() const {
    struct stat stat;
    return ::fstat(Fd(*this), &stat) == 0 && Describe(stat).changed == version_.changed;
  }
  // A file that changed less than two seconds before `now` could change again without a new
  // time, because some file systems count in steps. Some have no time of change of their own.
  static bool Settled(const Version& version, std::chrono::system_clock::time_point now) {
    return std::max(version.written, version.changed).first < std::chrono::system_clock::to_time_t(now) - 2;
  }
  static Version VersionAt(const std::string& path) {
    struct stat stat;
    if (::stat(path.c_str(), &stat) < 0) IOError(path);
    return Describe(stat);
  }
  bool SameContent() const override {
    struct stat stat;
    // A compute thread asks this, which does not open a file.
    const Fd fd(*this, false);
    if ((fd >= 0 ? ::fstat(fd, &stat) : ::stat(path_.c_str(), &stat)) < 0) return false;
    auto current = Describe(stat);
    current.changed = version_.changed;
    return current == version_;
  }
  ~LocalFile() override {
#if defined(__APPLE__)
    if (auto* map = map_.load(std::memory_order_relaxed); map && map != MAP_FAILED) ::munmap(map, size_);
#endif
    if (fd_ >= 0) ::close(fd_);
  }
  int64_t size() const override { return size_; }
  std::string_view path() const override { return path_; }
  // Asks the kernel to read these bytes, and does not wait for them. It may ignore that.
#if defined(__linux__) || defined(__APPLE__)
  static constexpr bool kCanPrepare = true;
  void Prepare(int64_t offset, int64_t bytes) const noexcept override {
    // One call on Linux reads no more than the read-ahead of the disk, which is often 128 KiB.
    constexpr int64_t step = 128 << 10;
    try {
      const Fd fd(*this, false);
      if (fd < 0) return;
      for (int64_t size; bytes > 0; offset += size, bytes -= size) {
        size = std::min(step, bytes);
#if defined(__APPLE__)
        radvisory range{offset, static_cast<int>(size)};
        (void)::fcntl(fd, F_RDADVISE, &range);
#else
        (void)::posix_fadvise(fd, offset, size, POSIX_FADV_WILLNEED);
#endif
      }
    } catch (...) {
      // The read that follows says it.
    }
  }
#else
  static constexpr bool kCanPrepare = false;
  void Prepare(int64_t, int64_t) const noexcept override {}
#endif
#if defined(__linux__)
  bool ReadsAhead(int64_t bytes) const noexcept override {
    // The first is there for a whole disk and for NFS, the second for a partition.
    for (const char* place : {"/sys/class/bdi/%u:%u/read_ahead_kb", "/sys/dev/block/%u:%u/../queue/read_ahead_kb"}) {
      char path[64], text[24];
      std::snprintf(path, sizeof(path), place, major(version_.device), minor(version_.device));
      const int file = ::open(path, O_RDONLY | O_CLOEXEC);
      if (file < 0) continue;
      const auto length = ::read(file, text, sizeof(text));
      ::close(file);
      int64_t kilobytes = 0;
      if (length > 0) (void)std::from_chars(text, text + length, kilobytes);
      return kilobytes >= bytes >> 10;
    }
    return false;
  }
#endif
  bool CanReadAvailable() const noexcept override {
#if defined(__linux__) || defined(__APPLE__)
    return true;
#else
    return false;
#endif
  }
  std::size_t ReadAvailable(int64_t offset, std::span<std::byte> bytes) const override {
#if defined(__linux__)
    iovec range{bytes.data(), bytes.size()};
    const Fd fd(*this, false);
    if (fd < 0) return 0;  // An I/O thread opens it again.
    ProfileScope io(ProfileScope::Current(), "ParquetScan.IO", ProfilePhase::Read);
    const auto got = ::preadv2(fd, &range, 1, offset, RWF_NOWAIT);
    if (got < 0) {
      if (errno == EAGAIN || errno == EINTR || errno == EOPNOTSUPP) return 0;
      IOError(path_);
    }
    // 0 can also mean that nothing is in memory: Linux 5.9 and 5.10 have this bug, see preadv2(2). At the real end, the
    // read that follows finds out.
    io.bytes = got;
    return static_cast<std::size_t>(got);
#elif defined(__APPLE__)
    // Only the smallest reads, which are those of page headers and of the ends of files. To hand one of these to another thread takes longer
    // than to read it. All others are for the I/O threads, which copy while the rest decodes. With all reads here, a query with 4 threads
    // took up to a third longer, and with the first look at each column here, an I/O thread does not widen that to the whole column.
    if (bytes.size() > kSmallRead) return 0;
    const Fd fd(*this, false);
    if (fd < 0) return 0;  // An I/O thread opens it again.
    bytes = bytes.first(InMemory(offset, bytes.size()));
    if (bytes.empty()) return 0;
    ProfileScope io(ProfileScope::Current(), "ParquetScan.IO", ProfilePhase::Read);
    const auto got = ::pread(fd, bytes.data(), bytes.size(), offset);
    if (got < 0) {
      if (errno == EINTR) return 0;
      IOError(path_);
    }
    io.bytes = got;
    return static_cast<std::size_t>(got);
#else
    return 0;
#endif
  }
  void Read(int64_t offset, std::span<std::byte> bytes) const override {
    while (!bytes.empty()) {
      ProfileScope io(ProfileScope::Current(), "ParquetScan.IO", ProfilePhase::Read);
      const auto got = ::pread(Fd(*this), bytes.data(), bytes.size(), offset);
      if (got < 0) { if (errno == EINTR) continue; IOError(path_); }
      if (got == 0) FileTruncated(path_);
      io.bytes = got;
      offset += got;
      bytes = bytes.subspan(got);
    }
  }
  void ReadPair(int64_t offset, std::span<std::byte> first, size_t gap,
                std::span<std::byte> second) const override {
    // readv fills vectors in order. The final vector overwrites the gap
    // bytes in the second destination before either page becomes visible.
    std::array<iovec, 3> ranges{{{first.data(), first.size()}, {second.data(), gap},
                                {second.data(), second.size()}}};
    const auto got = [&] {
      ProfileScope io(ProfileScope::Current(), "ParquetScan.IO", ProfilePhase::Read);
      auto got = ::preadv(Fd(*this), ranges.data(), ranges.size(), offset);
      if (got > 0) io.bytes = got;
      return got;
    }();
    if (got < 0 && errno != EINTR) IOError(path_);
    const size_t read = got < 0 ? 0 : static_cast<size_t>(got);
    if (read < first.size()) Read(offset + read, first.subspan(read));
    const size_t start = first.size() + gap;
    const size_t filled = read > start ? read - start : 0;
    if (filled < second.size()) Read(offset + start + filled, second.subspan(filled));
  }
 private:
  static Version Describe(const struct stat& stat) {
#if defined(__APPLE__)
    const auto &written = stat.st_mtimespec, &changed = stat.st_ctimespec;
#else
    const auto &written = stat.st_mtim, &changed = stat.st_ctim;
#endif
    return {stat.st_dev, stat.st_ino, stat.st_size, {written.tv_sec, written.tv_nsec}, {changed.tv_sec, changed.tv_nsec}};
  }
#if defined(__APPLE__)
  // For InMemory(). A file on a network drive has none, because even a read of what is in memory can ask the server first.
  void* Map() const {
    struct statfs drive;
    const Fd fd(*this);
    if (!regular_ || size_ <= 0 || ::fstatfs(fd, &drive) != 0 || !(drive.f_flags & MNT_LOCAL)) return MAP_FAILED;
    return ::mmap(nullptr, size_, PROT_READ, MAP_SHARED, fd, 0);
  }
  // How many of these bytes, from the first one on, are in memory now. macOS has no read that takes only these, but it tells it of the
  // pages of a mapping. Nobody reads through this mapping, so it does no harm if the file gets shorter. A page can go before the read
  // that follows, which then waits for the disk.
  size_t InMemory(int64_t offset, size_t bytes) const {
    void* map = map_.load(std::memory_order_acquire);
    if (!map) {
      void* mine = Map();
      if (map_.compare_exchange_strong(map, mine, std::memory_order_acq_rel, std::memory_order_acquire)) map = mine;
      else if (mine != MAP_FAILED) ::munmap(mine, size_);  // Another thread was first.
    }
    if (map == MAP_FAILED || offset < 0 || offset >= size_) return 0;
    static const int64_t page = ::getpagesize();
    const auto end = offset + static_cast<int64_t>(std::min<uint64_t>(bytes, size_ - offset));
    for (auto at = offset / page * page; at < end;) {
      std::array<char, 64> pages;
      const auto count = std::min<int64_t>((end - at + page - 1) / page, pages.size());
      if (::mincore(static_cast<char*>(map) + at, count * page, pages.data()) != 0) return 0;
      const auto missing = std::ranges::find_if(pages.begin(), pages.begin() + count, [](char c) { return !(c & MINCORE_INCORE); });
      at += (missing - pages.begin()) * page;
      if (missing != pages.begin() + count) return static_cast<size_t>(std::max<int64_t>(at - offset, 0));
    }
    return static_cast<size_t>(end - offset);
  }
  mutable std::atomic<void*> map_{nullptr};
#endif
  static int Open(const std::string& path, bool wait, Version& version, bool& regular) {
    const int fd = SharedDescriptor::Open([&] { return ::open(path.c_str(), O_RDONLY | O_CLOEXEC | (wait ? 0 : O_NONBLOCK)); });
    if (fd < 0) IOError(path);
    struct stat stat;
    if (::fstat(fd, &stat) < 0) {
      const auto error = errno; ::close(fd); IOError(path, error);
    }
    version = Describe(stat);
    regular = S_ISREG(stat.st_mode);
    return fd;
  }
  // The descriptor for one call.
  class Fd {
   public:
    explicit Fd(const LocalFile& file, bool may_open = true) : fd_(file.fd_) { if (file.shared_) fd_ = use_.emplace(*file.shared_, may_open); }
    operator int() const { return fd_; }

   private:
    std::optional<SharedDescriptor::Use> use_;
    int fd_;
  };
  void CheckAgain(const LocalFile& again) const;
  Version version_;
  bool regular_;
  int fd_;
  mutable std::mutex footers_mutex_;
  std::vector<std::weak_ptr<const FooterColumns>> footers_;
  std::optional<SharedDescriptor> shared_;  // In place of `fd_`.
  std::string path_;
  int64_t size_;
};
#endif

// Whether nothing at all is different. Fails if it is more than the time of change.
bool Untouched(LocalFile::Version now, const LocalFile::Version& planned, std::string_view path) {
  if (now == planned) return true;
  now.changed = planned.changed;
  if (now != planned) FileChanged(path);
  return false;
}

// Fails unless this is the file that was planned. Its time of change also moves with a new hard link, other permissions
// or another owner. If nothing else is different, the footer decides: with the same one, a new plan would be the same.
// New data in place goes unnoticed only if somebody has also set the old time of writing back and the footer is the same.
void CheckFile(const LocalFile& file, const LocalFile::Version& planned, const FooterColumns& footer) {
  if (!Untouched(file.version(), planned, file.path()) && !footer.IsFooterOf(file)) FileChanged(file.path());
}

#if !defined(_WIN32)
// The same after it was closed. Whoever reads has the end of the file, so at least one of these is there.
void LocalFile::CheckAgain(const LocalFile& again) const {
  if (Untouched(again.version_, version_, path_)) return;
  std::shared_ptr<const FooterColumns> footer;
  {
    std::lock_guard lock(footers_mutex_);
    for (const auto& known : footers_) if ((footer = known.lock())) break;
  }
  if (!footer || !footer->IsFooterOf(again)) FileChanged(path_);
}
#endif

// Whether the path still leads to that file. Anything else there is not opened, and opening does not wait: a named pipe
// would do so for its writer.
void CheckPath(const std::string& path, const LocalFile::Version& planned, const FooterColumns& footer) {
  if (!Untouched(LocalFile::VersionAt(path), planned, path)) CheckFile(LocalFile(path, false), planned, footer);
}

class BytesInMemory final : public File {
 public:
  BytesInMemory(Buffer bytes, std::string name) : bytes_(std::move(bytes)), name_(std::move(name)) {}
  int64_t size() const override { return static_cast<int64_t>(bytes_.size()); }
  std::string_view path() const override { return name_; }
  bool CanReadAvailable() const noexcept override { return true; }
  std::size_t ReadAvailable(int64_t offset, std::span<std::byte> to) const override {
    Read(offset, to);
    return to.size();
  }
  void Read(int64_t offset, std::span<std::byte> to) const override {
    if (offset < 0 || uint64_t(offset) > bytes_.size() || to.size() > bytes_.size() - offset)
      throw EngineError(ErrorCode::IO, "Parquet read beyond the end of the file");
    if (!to.empty()) std::memcpy(to.data(), bytes_.data() + offset, to.size());
  }

 private:
  const Buffer bytes_;
  const std::string name_;
};

}  // namespace

void ReadTogether(size_t count, size_t at_once, const CancelToken& cancel,
                  const std::function<void(size_t, const std::function<void()>&)>& run_waiting,
                  const std::function<void(size_t, const CancelToken&)>& read) {
  if (count == 1) return read(0, cancel);
  // It only learns of a cancel from `tell`. So a token that the application keeps after its read agrees with its callback.
  CancelSource stop;
  const auto tell = [&] {
    CancelledTokens to_tell;
    stop.Cancel(to_tell);
    to_tell.Tell();
  };
  const auto follow = cancel.OnCancel(tell);
  std::mutex mutex;
  std::exception_ptr error;
  std::atomic<size_t> next{0};
  const std::function<void()> work = [&] {
    try {
      for (size_t i; (i = next.fetch_add(1, std::memory_order_relaxed)) < count;) read(i, stop.token());
    } catch (...) {
      {
        std::lock_guard lock(mutex);
        if (error) return;
        error = std::current_exception();
      }
      next = count;
      tell();
    }
  };
  if (run_waiting) run_waiting(std::min(count, at_once) - 1, work);
  else work();
  if (error) std::rethrow_exception(error);
}

ReadAhead& HostReadAhead() {
  static ReadAhead limits;
  return limits;
}

std::vector<FileRange> PlanRequests(std::vector<FileRange> wanted, int64_t always, int64_t gap, int64_t most) {
  std::ranges::sort(wanted, {}, &FileRange::begin);
  std::vector<FileRange> requests;
  int64_t useful = 0;  // Of the last one.
  for (auto range : wanted) {
    if (!requests.empty()) {
      auto& last = requests.back();
      range.begin = std::max(range.begin, last.end);
      if (range.begin >= range.end) continue;  // Another one has it.
      const auto between = range.begin - last.end, waste = last.size() - useful + between;
      if (between <= std::max(gap, always) && waste <= std::max(always, useful + range.size()) && range.end - last.begin <= most) {
        useful += range.size();
        last.end = range.end;
        continue;
      }
    }
    for (; range.size() > most; range.begin += most) requests.push_back({range.begin, range.begin + most});
    if (range.size() > 0) requests.push_back(range);
    if (!requests.empty()) useful = requests.back().size();
  }
  return requests;
}

HostFile::HostFile(std::shared_ptr<RandomAccessFile> file, CancelToken cancel, std::shared_ptr<RequestTimes> times)
    : file_(std::move(file)), name_(std::make_shared<const std::string>(file_->name())), cancel_(std::move(cancel)),
      times_(std::move(times)) {
  const auto size = file_->size();
  if (size > INT64_MAX) throw EngineError(ErrorCode::Invalid, "file is too large");
  size_ = static_cast<int64_t>(size);
}

void HostFile::Request(int64_t offset, std::span<std::byte> to, const CancelToken& cancel, ProfileSlot* profile) const {
  if (cancel.cancelled()) ThrowCancelled();
  const auto read = [&] {
    ProfileScope io(profile, "ParquetScan.IO", ProfilePhase::Read);
    // What the thread computes meanwhile, such as a copy from memory, is no waiting. More threads would not help it.
    const auto began = std::chrono::steady_clock::now();
    const auto cpu = QueryProfiler::ThreadCpu();
    const ApplicationCall call;
    io.bytes = file_->ReadAt(static_cast<uint64_t>(offset), to, cancel);
    const auto took = std::chrono::nanoseconds(std::chrono::steady_clock::now() - began).count();
    times_->Note(std::max<int64_t>(0, took - static_cast<int64_t>(QueryProfiler::ThreadCpu() - cpu)));
    return io.bytes;
  }();
  if (cancel.cancelled()) ThrowCancelled();
  if (read != to.size())
    throw EngineError(ErrorCode::IO, (name_->empty() ? "a file" : "file '" + *name_ + "'") + " of the application gave " + std::to_string(read) +
                                         " bytes instead of " + std::to_string(to.size()) + " at offset " + std::to_string(offset));
}

void HostFile::Fetch(const std::vector<FileRange>& requests, std::span<const FileRange> needed, const std::shared_ptr<QueryBudget>& budget,
                     size_t at_once, const std::function<void(size_t, const std::function<void()>&)>& run_waiting) {
  if (requests.empty()) return;
  std::vector<MutableBuffer> buffers;
  buffers.reserve(requests.size());
  for (const auto& request : requests) {
    if (request.begin < 0 || request.end > size_) throw EngineError(ErrorCode::IO, "Parquet read beyond the end of the file");
    buffers.push_back(MutableBuffer::Allocate(budget, request.size()));
  }
  auto* const profile = ProfileScope::Current();
  failed_ = true;
  ReadTogether(requests.size(), at_once, cancel_, run_waiting, [&](size_t i, const CancelToken& cancel) {
    Request(requests[i].begin, {buffers[i].data(), buffers[i].size()}, cancel, profile);
  });
  failed_ = false;
  for (size_t i = 0; i < requests.size(); ++i) {
    uint64_t left = 0;
    for (const auto& part : needed) left += std::max<int64_t>(std::min(part.end, requests[i].end) - std::max(part.begin, requests[i].begin), 0);
    windows_->Add(requests[i].begin, std::move(buffers[i]), left);
  }
}

void Windows::Add(int64_t begin, MutableBuffer bytes, uint64_t left) {
  std::lock_guard lock(mutex_);
  windows_.push_back({begin, std::move(bytes), left});
}
void Windows::Clear() noexcept {
  std::lock_guard lock(mutex_);
  windows_.clear();
}
bool Windows::empty() const {
  std::lock_guard lock(mutex_);
  return windows_.empty();
}
int64_t Windows::Ahead(int64_t offset) const {
  std::lock_guard lock(mutex_);
  auto end = offset;
  for (bool more = true; more;) {
    more = false;
    for (const auto& window : windows_)
      if (const auto last = window.begin + std::ssize(window.bytes); window.begin <= end && last > end) end = last, more = true;
  }
  return end - offset;
}
void Windows::Keep(std::span<const FileRange> needed) {
  std::lock_guard lock(mutex_);
  std::erase_if(windows_, [&](const Window& window) {
    return std::ranges::none_of(needed, [&](const FileRange& range) { return range.begin < window.begin + std::ssize(window.bytes) && window.begin < range.end; });
  });
}
bool Windows::Has(const FileRange& range) const {
  std::lock_guard lock(mutex_);
  return std::ranges::any_of(windows_, [&](const Window& window) {
    return window.begin <= range.begin && range.end <= window.begin + std::ssize(window.bytes);
  });
}
size_t Windows::bytes() const {
  std::lock_guard lock(mutex_);
  size_t bytes = 0;
  for (const auto& window : windows_) bytes += window.bytes.size();
  return bytes;
}
size_t Windows::Take(int64_t offset, std::span<std::byte> to) {
  std::lock_guard lock(mutex_);
  size_t done = 0;
  for (size_t i = 0; i < windows_.size() && done < to.size();) {
    auto& window = windows_[i];
    const auto at = offset + static_cast<int64_t>(done) - window.begin;
    if (at < 0 || at >= std::ssize(window.bytes)) {
      ++i;
      continue;
    }
    const auto count = std::min<size_t>(to.size() - done, window.bytes.size() - at);
    std::memcpy(to.data() + done, window.bytes.data() + at, count);
    done += count;
    window.left -= std::min<uint64_t>(window.left, count);
    if (!window.left) windows_.erase(windows_.begin() + i);
    i = 0;  // The next window can be anywhere.
  }
  return done;
}

void HostFile::Read(int64_t offset, std::span<std::byte> to) const {
  if (offset < 0 || offset > size_ || to.size() > uint64_t(size_ - offset))
    throw EngineError(ErrorCode::IO, "Parquet read beyond the end of the file");
  const auto known = ReadAvailable(offset, to);
  if (known == to.size()) return;
  failed_ = true;
  Request(offset + known, to.subspan(known), cancel_, ProfileScope::Current());
  failed_ = false;
}

namespace {
bool IsHostFile(const File* file) { return dynamic_cast<const HostFile*>(file); }

// What MemoryFile() returns. A scan takes the bytes from it and never calls ReadAt.
class BytesFile final : public RandomAccessFile {
 public:
  BytesFile(std::span<const std::byte> bytes, std::shared_ptr<const void> owner, std::string name)
      : bytes(bytes), owner(std::move(owner)), name_(std::move(name)) {}
  uint64_t size() const override { return bytes.size(); }
  std::string name() const override { return name_; }
  std::size_t ReadAt(uint64_t offset, std::span<std::byte> to, const CancelToken&) override {
    const auto from = bytes.subspan(std::min<uint64_t>(offset, bytes.size()));
    const auto count = std::min(from.size(), to.size());
    if (count) std::memcpy(to.data(), from.data(), count);
    return count;
  }
  const std::span<const std::byte> bytes;
  const std::shared_ptr<const void> owner;

 private:
  const std::string name_;
};

class Plan;

uint64_t ReductionWorkingBytes(const Plan& plan,
    std::span<const std::size_t> selected, std::size_t eager_columns,
    std::size_t output_columns, std::size_t contexts, uint64_t cap);

struct Partition {
  Partition(std::string path, std::optional<LocalFile::Version> version, std::shared_ptr<File> file, FileMetadata&& metadata)
      : path(std::move(path)), version(version), file(std::move(file)), layout(std::move(metadata)),
        empty(std::ranges::none_of(metadata.groups, [](const auto& g) { return g.rows > 0; })) {}
  Partition(const Partition& other, FileLayout layout)
      : path(other.path), version(other.version), file(other.file), layout(std::move(layout)), empty(other.empty) {}
  // Whether the path still leads to the file that was planned. Any other kind of file never changes.
  void CheckVersion() const { if (version) CheckPath(path, *version, *layout.columns); }
  std::string path;  // Only for errors if there is a `file`.
  std::optional<LocalFile::Version> version;  // Of a local file. It has no `file`: whoever reads opens it.
  std::shared_ptr<File> file;
  FileLayout layout;
  bool empty;  // No rows.
};

// The local file of a part, if it is still the one that was planned. All who read it at the same time get the same one, as they name the place of each
// read. Each of them opens it first and lets go of that: on a network drive only an open asks the server if the file is still the same one. A named pipe
// in its place has another version, and waiting for its writer could take forever.
std::shared_ptr<LocalFile> OpenPart(const Partition& part) {
#if defined(_WIN32)
  auto mine = std::make_shared<LocalFile>(part.path);
  CheckFile(*mine, *part.version, *part.layout.columns);
  return mine;
#else
  struct Known {
    LocalFile::Version version;
    std::weak_ptr<LocalFile> file;
  };
  struct Files {
    std::mutex mutex;
    // By the path, as that is how a file is opened again. Somebody who knows it by another name may not depend on this one.
    std::map<std::string, Known, std::less<>> files;
  };
  auto& open = OfThisProcess<Files>();  // Before the file, whose end may not fail.
  SharedDescriptor::MakeRoom();
  const std::shared_ptr<LocalFile> mine(new LocalFile(part.path, false), [&open, epoch = CurrentForkEpoch()](LocalFile* file) {
    const std::unique_ptr<LocalFile> closes_last(file);
    if (epoch != CurrentForkEpoch()) return;
    std::lock_guard lock(open.mutex);
    const auto at = open.files.find(file->path());
    if (at != open.files.end() && at->second.file.expired()) open.files.erase(at);
  });
  CheckFile(*mine, *part.version, *part.layout.columns);
  // Nobody may let go of a file with the lock, as the last one to do so takes it again.
  auto file = mine;
  {
    std::lock_guard lock(open.mutex);
    auto& known = open.files[part.path];
    auto other = known.version == mine->version() ? known.file.lock() : nullptr;
    if (other) {
      file.swap(other);  // `mine` keeps the other one.
    } else {
      mine->Share();
      known = {mine->version(), mine};
    }
    file->Knows(part.layout.columns);
  }
  return file;
#endif
}

// Each extra ticket starts another range in the preceding ticket's group.
struct RangeBoundary { size_t ticket; int64_t row; };

struct ColumnCursor {
  PageInput input;
  ColumnReader reader;
};
// About what a reader takes. `passing` is the part of `all` that the next stage takes for a batch, once it has that. A batch of
// `rows` rows takes `batch` with its texts.
struct ReaderNeeds { uint64_t all = 0, passing = 0, batch = 0, rows = 1; };
struct Context {
  Context(const std::shared_ptr<QueryBudget>& budget, std::pmr::memory_resource* resource)
      : decoder(budget), columns(resource), chunks(resource), needed_all(resource), levels(resource), indices(resource), position_matches(resource), mask(resource), answers(resource), entry_pauses(resource), new_entries(resource), passing_entries(resource), unused_mask(resource), candidates(resource), filters(resource), output(resource), summary(resource), entries(resource), tellable(resource) {}
  const Partition* partition = nullptr;
  std::shared_ptr<LocalFile> opened;
  std::optional<HostFile> host;
  std::unique_ptr<Windows> windows;  // Null if the application reads no file.
  const File* file = nullptr;
  // `planned` is the file of the plan, or null for a local one that this context opens.
  void SetFile(const File* planned, const CancelToken& cancel) {
    host.reset();
    if (const auto* of_host = dynamic_cast<const HostFile*>(planned)) planned = &host.emplace(*of_host, cancel, windows.get());
    file = planned;
  }
  // The error of an index, which a scan can do without, unless it is one of the application.
  bool CanIgnore(const EngineError& error) const {
    return error.code() == ErrorCode::ResourceLimit && !(host && host->failed());
  }
  const VectoredFile* vectored = nullptr;
  std::optional<bool> system_reads_ahead;  // For `vectored`, once it matters.
  bool SystemReadsAhead() {
    if (!system_reads_ahead) system_reads_ahead = vectored->ReadsAhead(PageInput::kReadAhead);
    return *system_reads_ahead;
  }
  const FileLayout* layout = nullptr;
  GroupStats stats;
  void OpenForRead() {
    unverified = true;
    if (file) return;
    opened = OpenPart(*partition);
    file = vectored = opened.get();
    system_reads_ahead.reset();
  }

  ZstdDecoder decoder;
  std::pmr::vector<ColumnCursor> columns;
  std::pmr::vector<ColumnRange> chunks;  // Of the current row group, one for each of `columns`.
  std::pmr::vector<uint8_t> needed_all;  // For each of `columns`, whether the last row group needed all of its pages.
  std::pmr::vector<int16_t> levels;
  std::pmr::vector<uint32_t> indices, position_matches;
  std::pmr::vector<uint64_t> mask;
  std::pmr::vector<Column> filters, output;
  ScanSummary summary;  // Of the last row group that its statistics have answered.
  // Why the context comes back to the row group that it has taken without having opened it: it has looked into dictionaries, or it has
  // told what is known of some columns and will read the others.
  enum class Stays : uint8_t { No, Looked, Told, Bloom, BloomWait };
  Stays stays = Stays::No;
  std::array<size_t, 65> bloom_claimed{};
  uint8_t bloom_claimed_count = 0;
  bool bloom_is_probe = false;
  // For each of State::summaries_, what it has found in the dictionary, and whether its extremes can be told without the others.
  std::pmr::vector<std::optional<FloatEntries>> entries;
  std::pmr::vector<bool> tellable;
  std::size_t group = 0;
  int64_t begin = 0, end = 0;
  bool split = false;
  int64_t row = 0, search_row = 0, payload_row = 0;
  size_t hidden_at = 0;  // The next range of hidden rows.
  int64_t hidden_until = 0;  // Where a long range ends that is being skipped.
  uint32_t filter_rows = 0, filter_offset = 0, advance = 0;
  double filter_text = 0, search_text = 0;  // The length of the texts in a row of `filters`, and of the late search.
  std::span<uint32_t> matches;
  size_t slice = 0, saved_offset = 0;
  size_t pos_index = 0, pos_end = 0;
  std::optional<PageSelection> selection;
  // The row group of which `selection` has all pages. The next part of the same one needs no other look at its index.
  std::optional<size_t> located;
  size_t interval = 0;
  uint64_t profile_start = 0;
  bool observe_keys = false, checked_payload_index = false, dense_positions = false;
  bool skips_index = false;  // Of this row group. See SkipsIndex().
  bool EarlyPayloadMatch(uint64_t skip) const { return row == payload_row && skip <= filter_rows / 8; }
  // `encoded_filter` says that `mask` holds the rows to test, and that text may still be encoded.
  // `unread` says that the slice of a scan without filters has hidden rows. Hydrate reads the others.
  bool encoded_filter = false, fused = false, unread = false;
  // The filter column whose dictionary rejected the last batch. Ask it first.
  std::optional<size_t> rejecting_slot;
  // What the scan knows about one condition on the current dictionary.
  struct EntryAnswers {
    explicit EntryAnswers(std::pmr::memory_resource* resource) : known(resource), passes(resource) {}
    std::pmr::vector<uint32_t> known, passes;  // One bit per entry.
    uint32_t entries_known = 0;
    uint64_t rows = 0;  // Rows tested, to compare with the entries they needed.
    std::optional<bool> null;
    bool null_fails = false;
  };
  std::pmr::vector<EntryAnswers> answers;
  // Row groups to read as text after one in which few entries repeated.
  struct EntryPause { uint32_t groups = 0, backoff = 1; };
  std::pmr::vector<EntryPause> entry_pauses;
  std::pmr::vector<uint32_t> new_entries, passing_entries;
  std::pmr::vector<uint64_t> unused_mask;
  // A scan with a top-K cutoff can read the sort key before the other filter
  // columns, which then skip rows that cannot win. The choice holds until the
  // batch is filtered, because a decoder may suspend in between.
  enum class First : uint8_t { Undecided, Key, Filters };
  First first = First::Undecided;
  TopKCutoff::View cutoff;
  Column key;                           // Rows of the key batch not yet filtered.
  uint32_t key_rows = 0, key_begin = 0; // Their number and first bit in candidates.
  std::pmr::vector<uint64_t> candidates;
  Column key_values;                    // The key of the current filter batch, if read first.
  bool key_ready = false;
  int64_t key_row = 0, filter_row = 0;  // Source rows the readers have reached.
  // Batches to filter before trying the key first again.
  uint32_t key_pause = 0, key_backoff = 1;
  bool pair_filters = false, allow_chunk_read = false;
  bool unverified = false;  // Whether something was read since the last look at the file.
  ReadAheadPolicy blocking_io;
  QueryState* io_query = nullptr;
  bool active = false, reading = false;
  // See State::MayRead().
  bool counted = false;
  uint64_t starting = 0;
  ReaderNeeds needs;
  std::optional<uint32_t> rests;
  bool ended = false;
  // Nothing more comes from here. A sort or a join further up can need the memory long before the query ends.
  void LetGo(const std::shared_ptr<QueryBudget>& budget) {
    const auto empty = [](auto&... lists) { (std::remove_reference_t<decltype(lists)>(lists.get_allocator()).swap(lists), ...); };
    decoder = ZstdDecoder(budget);
    empty(columns, chunks, needed_all, levels, indices, position_matches, mask, answers, entry_pauses, new_entries, passing_entries, unused_mask,
          candidates, filters, output, entries, tellable, summary.extremes, summary.present);
    key = key_values = {};
    selection.reset();
    located.reset();
#if defined(__APPLE__)
    group_buffer = {};
#endif
  }
#if defined(__APPLE__)
  bool initial_prepare = true, range_read = false, has_body = false;
  MutableBuffer group_buffer;
  int64_t group_begin = 0;
  std::size_t group_bytes = 0;
#endif
};

class State final : public ScanState {
 public:
  State(const Plan& plan, std::shared_ptr<QueryBudget> budget,
        const ScanProjection& projection, std::size_t contexts, std::span<const ScanKeyFilter> keys);
  ScanResult Next(QueryState&, std::size_t, uint64_t max_rows, ScanWork&) override;
  bool IsOutOfOrder(size_t) const override;
  std::optional<uint64_t> NextOrdinal(std::size_t) const override;
  std::optional<uint64_t> WaitsForRow(std::size_t, uint64_t, std::size_t) const override;
  std::optional<std::span<const Column>> BorrowOutput(std::size_t, uint32_t) override;
  std::optional<std::span<const Column>> ReadNarrowDecimalOutput(std::size_t, uint32_t) override;
  ScanOutput Hydrate(std::size_t, uint32_t, std::span<const uint32_t>) override;
  uint64_t ReductionWorkingBytes(uint64_t cap) const override;
  void SetOwner(const ScanOwner& owner) override { owner_ = &owner; }
  void ShareCounts(std::shared_ptr<ReaderCounts> counts) override {
    counts_ = std::move(counts);
    has_seats_ = true;
  }
  void RequestCancel() noexcept override;
  bool IsReading(std::size_t index) const override {
    return host_reads_ && host_reads_[index].load(std::memory_order_acquire);
  }
  bool HasToRest(const QueryState&, std::size_t) const override;
  bool HasNoRoom(std::size_t index) const override {
    return index < contexts_.size() && contexts_[index].rests && contexts_[index].rests == counts_->room.load(std::memory_order_seq_cst);
  }
  bool OneMoreCanWait(std::size_t index, uint64_t rows) const override;
  void CallerMayStop() override { caller_may_stop_ = true; }
  size_t Readers(const QueryState&) const;
  bool IsSurplus(const QueryState&, std::size_t index) const;
#if defined(__APPLE__)
  void EnableAdaptiveIO() override {
    // The reduction planner qualified a complete contiguous Apple range.
    adaptive_io_ = !host_reads_;
  }
#endif
 private:
  ScanResult ReadNext(QueryState&, std::size_t, uint64_t max_rows, ScanWork&);
  std::span<const uint64_t> PositionsIn(const RowGroup& group, int64_t begin, int64_t end) const;
  void PlanRanges(size_t contexts, std::span<const ScanKeyFilter> keys, const ScanProjection& projection);
  bool SeemInMemory(std::span<const size_t> unindexed) const;
  struct Range { size_t group; uint64_t begin, end; bool split; };
  std::optional<Range> RangeAt(size_t ticket) const;
  // What a reader can take next: the ticket, the one behind it, and the rows. No rows if none are left that the query needs.
  struct Part { size_t ticket, next; std::optional<Range> range; };
  Part NextPart(bool larger) const;
  // Takes exactly this part. False if another reader has done so.
  bool Claim(Context&, const Part&);
  std::optional<Part> MayRead(Context&, bool larger);
  // Whether a reader that needs `bytes` can start beside the others, which need `needed` in all, and those of them that have
  // no rows yet `starting`. What the others take goes up and down as they get to the next page, and as the next stage takes and
  // leaves their rows. That can happen to all of them at once. So all have to fit into the limit with all that they need,
  // whatever they have now. And beside the memory of the other stages as much as this one needs has to stay free, or what the
  // rows of all others take in the next stage.
  bool HasRoom(uint64_t needed, uint64_t starting, const ReaderNeeds& needs) const;
  uint64_t RowBytes(const ReaderNeeds& needs, uint64_t rows) const;
  uint64_t ConsumerNeeds(const ReaderNeeds& needs) const { return 2 * RowBytes(needs, consumer_rows_) + consumer_bytes_; }
  ReaderNeeds Needs(const Range&) const;
  // Whether no context reads any more.
  bool EndRead(Context&);
  void NoteRoom(QueryState&, bool nobody_reads = false);
  void CheckUnopened(const Context&);
  void CheckEmpty();
  void CheckEmptyBefore(size_t group);
  void UsePages(Context&);
  bool StartPayloadIndex(QueryState&, size_t, Context&, std::span<ColumnCursor>, uint64_t skip_rows);
  void ReadPending(Context&);
  void ReadHostPages(Context&);
  void FetchIndexes(QueryState&, Context&, const RowGroup&, std::span<const size_t> columns, size_t bounds);
  int64_t WindowBytes(const Context&, int64_t most = 0) const;
  // The next parts of a nested column. Returns how many bytes it may have at most.
  int64_t PlanNested(const Context& context, size_t column, bool ends_early, size_t pending, std::vector<FileRange>& wanted, std::vector<FileRange>& urgent) const;
  bool SkipsIndex(const Context&) const;
  // The places in `selected_` of the columns whose bounds can leave out pages.
  std::vector<size_t> Bounded(const Context&) const;
  void FetchRanges(QueryState&, Context&, std::vector<FileRange> wanted, std::span<const FileRange> urgent,
                   std::span<const FileRange> needed, int64_t room, size_t exact = 0);
  template <class Body> void StartStorageRead(QueryState&, std::size_t, Context&, Body body);
  // What the statistics say of all that the query needs to know of the rows of a row group: nothing, or something, or more together
  // with some dictionaries, or enough.
  enum class Known { No, Some, WithEntries, Yes };
  // For a context, about the part that it has taken. It then says of which columns in `tellable`.
  Known HasSummary(const RowGroup&, GroupStats&, Context* = nullptr) const;
  std::pair<Int128, Int128> Extremes(Context&, const FileLayout&, size_t summary) const;
  // For a column whose extremes have been told, one of them for each row of a batch. It changes nothing, and nobody reads the column.
  // Empty if it has to be read.
  Buffer StandIn(Context&, const FileLayout&, size_t column) const;
  // How many looks into dictionaries have spared a row group, and how many were in vain. A column with NaN has it in most row groups.
  std::atomic<uint32_t> looks_paid_{0}, looks_in_vain_{0};
  bool LooksPay() const { return looks_in_vain_.load(std::memory_order_relaxed) <= 4 + 4 * looks_paid_.load(std::memory_order_relaxed); }
  void ReadEntries(QueryState&, Context&, const RowGroup&);
  // Of all columns, or of the tellable ones and without the rows. False if there is no memory for the values.
  bool Summarize(Context&, bool all) const;
  void UseFile(Context&, const RowGroup&, const FileLayout&);
  bool TryReadPair(Context&, size_t, size_t, bool allow_gap);
  SelectedPrefix SelectScanRows(Context&, uint32_t count, ScanWork&);
  void FilterSearch(Context&, uint32_t count);
  ScanStatus Prepare(QueryState&, Context&, std::size_t index, std::span<ColumnCursor>, ScanWork&, uint64_t skip_rows = 0);
  std::span<const Column> ReadOutput(Context&, uint32_t rows, std::span<ColumnReader::ReadBuffers> = {});
#if defined(__APPLE__)
  void PlanReadGroup(Context&);
  bool TryReadGroup(Context&);
  void StartRead(QueryState&, std::size_t);
#endif
  const Plan& plan_;
  const std::span<const std::shared_ptr<const BoundExpr>> predicates_;
  std::shared_ptr<QueryBudget> budget_;
  BudgetResource resource_;
  std::pmr::vector<std::size_t> selected_, output_columns_;
  // Slots whose output is a string length. Empty if there are none.
  std::pmr::vector<bool> lengths_ = std::pmr::vector<bool>(&resource_);
  bool OutputsLength(size_t slot) const { return !lengths_.empty() && lengths_[slot]; }
  bool texts_stay_ = false;  // Whether the rows with them stay until the input has ended.
  // Slots whose output can have the numbers of dictionary entries. Empty if there are none.
  std::pmr::vector<bool> coded_ = std::pmr::vector<bool>(&resource_);
  bool OutputsCoded(size_t slot) const { return !coded_.empty() && coded_[slot]; }
  // An output that no filter has read, with all rows or a selection.
  Column ReadColumn(Context&, size_t slot, uint32_t rows, std::optional<std::span<const uint32_t>> selection);
  Column LengthOutput(Context&, size_t slot, uint32_t rows, std::optional<std::span<const uint32_t>> selection);
  std::size_t eager_columns_;
  std::pmr::vector<KeyLanes> key_lanes_{&resource_};  // Of each of these. The width is 0 if it cannot be the key of a join.
  bool late_search_ = false;
  size_t EarlyColumns() const { return eager_columns_ - late_search_; }
  // The key is the first filter column if a predicate reads it, otherwise the
  // first payload column. The columns read with or after it stay contiguous.
  const TopKCutoff* cutoff_ = nullptr;
  bool passes_places_ = false;  // Whether the next stage makes a column with the place of each row.
  bool batch_waits_ = false;  // See ScanProjection, also for the next ones.
  uint64_t made_row_bytes_ = 0, consumer_rows_ = 0, consumer_bytes_ = 0;
  bool key_filter_ = false;
  // The bound of a text key, which selects row groups but no rows.
  const TopKCutoff* text_cutoff_ = nullptr;
  size_t KeySlot() const { return key_filter_ ? 0 : eager_columns_; }
  std::pmr::vector<uint32_t> order_{&resource_};
  size_t GroupAt(size_t ticket) const { return order_.empty() ? ticket : order_[ticket]; }
  std::optional<uint64_t> BestRank(const RowGroup&) const;
  void OrderByText();
  bool Excluded(Context&) const;
  int64_t NextVisible(Context&) const;
  std::span<const uint32_t> SelectVisible(Context&, uint64_t first, uint32_t count) const;
  Column ReadVisibleText(Context&, size_t slot, uint64_t first, uint32_t count);
  void SelectCandidates(Context&, uint32_t count, ScanWork&);
  std::pmr::vector<StringPredicate> string_filters_;
  void BindEntryFilters();
  void PlanEntryFilters(Context&);
  std::optional<RuntimeFilter> integer_membership_;
  size_t membership_column_ = 0;
  std::pmr::vector<std::span<const StringPredicate>> column_terms_;
  // Per-predicate equality/IN Bloom filter clause over one eager column.
  struct BloomInt { Int128 value; uint64_t hash32, hash64; };
  struct BloomClause {
    size_t slot = 0;
    bool is_bytes = false;
    std::vector<BloomInt> integers;
    std::vector<uint64_t> byte_hashes;
  };
  enum BloomState : uint8_t { kBloomUnchecked = 0, kBloomLoading = 1, kBloomKeep = 2, kBloomPrunedUncounted = 3, kBloomPrunedCounted = 4 };
  std::vector<BloomClause> bloom_clauses_;
  std::unique_ptr<std::atomic<uint8_t>[]> bloom_states_;
  std::mutex bloom_claim_mutex_;
  std::atomic<uint32_t> bloom_paid_{0}, bloom_in_vain_{0};
  std::atomic<bool> bloom_probing_{false};
  bool BloomPays() const noexcept {
    return bloom_in_vain_.load(std::memory_order_relaxed) < 8 + 4 * bloom_paid_.load(std::memory_order_relaxed);
  }
  void BindBloomClauses();
  std::optional<ScanResult> CheckBloom(QueryState&, std::size_t index, Context&, const RowGroup&, const FileLayout&);
  void ReadBloomFilters(QueryState&, Context&, const RowGroup&);
  static bool ClauseMayMatchBloom(const BloomClause&, const FileLayout&, size_t column, std::span<const uint8_t> bitset) noexcept;
  static bool HasInDomainCandidate(const BloomClause&, BloomType) noexcept;
  void CountBloomPruned(size_t group) noexcept;
  // Per filter column, the predicates over it alone that reject null. A
  // dictionary without an entry that passes them rejects its data pages.
  struct DictionaryTest { BoundPlan plan; bool simple = true; };
  std::vector<DictionaryTest> dictionary_tests_;
  void BindDictionaryTests();
  // The late search column and a sort key that is read first do not take part.
  bool SkipsRejectedPages(size_t slot) const {
    return slot < EarlyColumns() && !dictionary_tests_.empty() && !(cutoff_ && key_filter_ && slot == KeySlot()) &&
        (!dictionary_tests_[slot].plan.predicates.empty() || (!column_terms_.empty() && !column_terms_[slot].empty()));
  }
  // A predicate over one string column, bound to that column alone. Its answer
  // depends only on the text, so a dictionary entry needs it once.
  struct EntryFilter { size_t predicate, column; BoundPlan plan; };
  std::vector<EntryFilter> entry_filters_;
  bool HasEntryFilter(size_t slot) const {
    return std::ranges::any_of(entry_filters_, [&](const auto& f) { return f.column == slot; });
  }
  size_t ApplyKnownAnswers(Context&, uint32_t count);
  // A column that only filters read, each of them no other column. In a row group whose statistics prove all
  // of these filters, the scan does not read it, but delivers a value that passes them for every row. To all
  // that follows, such a row group is like any other.
  struct SettledColumn {
    size_t slot;
    std::vector<std::shared_ptr<const BoundExpr>> negations;  // No row may meet one of these.
    std::once_flag made;
    uint8_t width = 0;
    Buffer values{};
  };
  void BindSettledColumns(std::span<const ScanKeyFilter> keys);
  // Null if the column has to be read.
  const Buffer* SettledValues(const FileLayout&, const RowGroup&, size_t slot, GroupStats&);
  std::deque<SettledColumn> settled_;
  // For each slot that only COUNT reads, what it gets in a row group without a NULL there. The scan does not read the
  // column then, so damage to it stays unnoticed.
  std::vector<std::unique_ptr<const ConstantColumn>> counted_;
  const MadeUpColumn* MadeUp(const RowGroup& group, size_t slot, const ColumnRange& column) const {
    if (const auto* made_up = group.MadeUp(selected_[slot])) return made_up;
    return !counted_.empty() && column.null_count == 0 ? counted_[slot].get() : nullptr;
  }
  uint32_t settled_rows_ = 0;  // The largest batch.
  std::atomic<size_t> ended_{0};  // How many contexts have let go.
  size_t SelectEntries(Context&, size_t filter, size_t active, ScanWork&);
  SelectedPrefix SelectWithEntries(Context&, uint32_t count, SelectedPrefix, ScanWork&);
  bool errors_wait_ = false;  // Whether a predicate that can fail has others behind it.
  // For each context, whether the application reads for it now. The thread of that call then owns the context, and
  // others only look here. Null if the application reads no file.
  std::unique_ptr<std::atomic<bool>[]> host_reads_;
  const ScanOwner* owner_ = nullptr;
  std::atomic<bool> stopped_{false};
  CancelSource cancel_;  // Of all reads of this execution.
  // One for each thread, but no more than there are parts to read. Any other one has nothing to do.
  std::pmr::vector<Context> contexts_;
  const size_t threads_;  // The memory is shared among all of them, also if they do not read.
  // See MayRead(). Other scans can have the same.
  std::shared_ptr<ReaderCounts> counts_ = std::make_shared<ReaderCounts>();
  bool has_seats_ = false;  // Of a union. Its contexts have other numbers here than in the query.
  // The number in the query of the context that calls. Only a step can begin a read, and not another read.
  std::size_t Caller(std::size_t index) const {
    assert(!has_seats_ || RunsAStep());
    return RunningContext(index);
  }
  SelectedRows* saving_ = nullptr;
  const SelectedRows* replay_ = nullptr;
  const HiddenRows* hidden_ = nullptr;  // Null as well if the rows were chosen by an earlier scan.
  std::pmr::vector<size_t> saved_columns_{&resource_};
  DecodedPages* pages_ = nullptr;
  bool nested_selected_ = false;
  // What the query needs to know of each output, if that is all it needs.
  struct Summary { size_t column; SummaryNeed need; };
  std::pmr::vector<Summary> summaries_{&resource_};
  bool summarizes_ = false;  // Whether that is all. Also set if it only needs the number of rows, which asks for no column.
  // A condition for each predicate. If no row of a row group meets one of them, all rows pass.
  std::vector<std::shared_ptr<const BoundExpr>> negations_;
  bool BindNegations();
  bool preserve_storage_;
  // No range from here on is read. It moves to the front once enough rows are known that pass the filter.
  std::atomic<uint64_t> end_row_;
  const uint64_t wanted_rows_;  // At least one, also for LIMIT 0, so that one batch always stays in `found_`.
  // Batches of rows before end_row_, by their place: where each one ends, and how many of its rows pass.
  struct Found { uint64_t end, rows; };
  std::mutex found_mutex_;
  std::pmr::vector<Found> found_{&resource_};
  uint64_t found_rows_ = 0;
  void CountFound(uint64_t end, uint64_t rows);
  bool PastEnd(const Context& context) const;
  bool parts_ahead_ = false;  // the boundaries are there only to keep more contexts busy
  uint64_t usual_parts_ = 0;  // How many parts a row group would have if there were not more so that all contexts end together.
  // Of the parts whose page index a filter could use so far, and what that left of them.
  std::atomic<uint64_t> indexed_rows_{0}, rows_left_{0};
  // For the row groups that are divided and whose contexts find the pages themselves, because the file has no index: the marks of
  // the first selected column, one for each part but the first, and then those of the next column. See FindPages().
  std::pmr::map<size_t, std::pmr::vector<PageMark>> page_marks_{&resource_};
  bool search_page_bounds_ = false;
  // Those of ScanProjection, on the places in `selected_`, and the places of their columns.
  std::vector<std::shared_ptr<const BoundExpr>> hints_;
  std::vector<size_t> hint_slots_;
  std::pmr::vector<RangeBoundary> boundaries_{&resource_};
  std::atomic<std::size_t> next_ticket_{0};
  const RequestTimes* times_ = nullptr;  // Of the files of the application.
  std::atomic<size_t> allowed_{1};       // As Readers() said when a context last took a row group.
  bool caller_may_stop_ = false;
  std::atomic<bool> empty_checked_{false};
  std::pmr::vector<uint8_t> checked_{&resource_};  // For each of several files, read and set through atomic_ref.
#if defined(__APPLE__)
  bool adaptive_io_ = false;
  std::atomic<bool> prefer_range_{false};
#endif
};

// Opens the local files of a data set in order. From the first one on whose end is not in memory, the next
// ones are open already, and the kernel reads their ends meanwhile. Otherwise each would wait for the disk.
class FileQueue {
 public:
  explicit FileQueue(const std::vector<ScanFile>& files) {
    for (const auto& file : files)
      if (!file.file) paths_.push_back(&file.path);
  }
  ~FileQueue() { ahead_.fetch_sub(opened_ - taken_, std::memory_order_relaxed); }
  FileQueue(const FileQueue&) = delete;
  // The next file. `footer_bytes` is a guess for its footer.
  std::unique_ptr<LocalFile> Next(size_t footer_bytes) {
    if (opened_ == taken_) Open(true);
    else ahead_.fetch_sub(1, std::memory_order_relaxed);
    auto file = std::move(open_[taken_++ % open_.size()]);
    if (LocalFile::kCanPrepare && !prepare_ && file->size() >= 12) {  // Shorter ones are refused unread.
      std::array<std::byte, 8> last;
      prepare_ = file->ReadAvailable(file->size() - 8, last) < last.size();
      if (prepare_) Prepare(*file, footer_bytes);  // Its start and its end at once.
    }
    if (prepare_) Fill(footer_bytes);
    return file;
  }

 private:
  // Counts the file only when it has its place. One that was counted but not kept would be left out.
  const LocalFile& Open(bool wait) {
    auto& place = open_[opened_ % open_.size()];
    const auto& path = *paths_[opened_];
    try {
      place = std::make_unique<LocalFile>(PathText(std::filesystem::absolute(PathFromText(path))), wait);
    } catch (const FileError& error) {
      throw FileError(error.error(), path);  // By the name that the caller knows.
    }
    ++opened_;
    return *place;
  }
  // How many files the queues of this process have open ahead. Together they take no more than a fourth of what the files of all tables may, or many
  // queries that are planned at the same time would leave nothing for those that read.
  struct FilesAhead { std::atomic<size_t> count{0}; };
  static size_t MostAhead() {
#if defined(_WIN32)
    return SIZE_MAX;
#else
    return SharedDescriptor::MostOpen() / 4;
#endif
  }
  static void Prepare(const LocalFile& file, size_t footer_bytes) noexcept {
    // The kernel reads ahead by itself in longer footers, and asking for more of them gained nothing.
    constexpr size_t most_bytes = 1 << 20;
    const int64_t end = std::min(footer_bytes, most_bytes) + (4 << 10);
    const auto from = std::max<int64_t>(file.size() - end, 0);
    if (from) file.Prepare(0, 4);
    file.Prepare(from, file.size() - from);
  }
  void Fill(size_t footer_bytes) noexcept {
    while (opened_ - taken_ < open_.size() && opened_ < paths_.size()) {
      // It counts before it is open, so that several queries at once do not take too many.
      bool may = ahead_.fetch_add(1, std::memory_order_relaxed) < MostAhead();
      try {
        if (may) Prepare(Open(false), footer_bytes);
      } catch (...) {
        // Next opens this file again when it is its turn, and fails then if it must. The queue holds no
        // other file at that time. So neither the error nor a low limit on open files is another one than
        // without the queue.
        may = false;
      }
      if (may) continue;
      ahead_.fetch_sub(1, std::memory_order_relaxed);
      return;
    }
  }
  std::atomic<size_t>& ahead_ = OfThisProcess<FilesAhead>().count;
  std::vector<const std::string*> paths_;
  size_t opened_ = 0, taken_ = 0;
  bool prepare_ = false;
  std::array<std::unique_ptr<LocalFile>, 8> open_;  // An SSD was as fast with 8 as with 100.
};

// The footers of the files that the application reads, several at once. Those of the others stay empty.
std::vector<Footer> ReadHostFooters(const std::vector<ScanFile>& inputs, const Share& share) {
  constexpr size_t kAtOnce = 16;
  std::vector<Footer> footers(inputs.size());
  std::vector<size_t> hosts;
  for (size_t f = 0; f < inputs.size(); ++f) if (IsHostFile(inputs[f].file.get())) hosts.push_back(f);
  if (hosts.empty()) return footers;
  const auto host = [&](size_t i) -> const HostFile& { return static_cast<const HostFile&>(*inputs[hosts[i]].file); };
  // Readers that share a block of memory would need a lock, and each of them has few footers.
  ReadTogether(hosts.size(), kAtOnce, host(0).cancel(), share.run_waiting, [&](size_t i, const CancelToken& cancel) {
    footers[hosts[i]] = FooterReader(1).Read(HostFile(host(i), cancel));
  });
  return footers;
}

struct BoundMetadata {
  BoundMetadata(const File& file, const std::shared_ptr<MemoryLedger>& ledger,
                const std::optional<std::vector<std::string>>& columns, const Share& share, bool binary_as_string)
      : data(ReadMetadata(file, columns, ledger, share, binary_as_string)) {}
  BoundMetadata(const std::vector<ScanFile>& inputs, const std::shared_ptr<MemoryLedger>& ledger,
                std::optional<std::vector<std::string>> columns, const Share& share, const TableColumns* table,
                const FileScanOptions& options)
      : data{} {
    // Reading can wait for a disk, so it stays on this thread. The others only decode.
    FileQueue queue(inputs);
    FooterReader reader(inputs.size());
    std::vector<Footer> footers = ReadHostFooters(inputs, share);
    std::vector<std::pair<std::string, std::optional<LocalFile::Version>>> files;
    files.reserve(inputs.size());
    for (size_t f = 0; f < inputs.size(); ++f) {
      if (const auto& file = inputs[f].file) {
        if (!IsHostFile(file.get())) footers[f] = reader.Read(*file);
        files.emplace_back(file->path(), std::nullopt);
        continue;
      }
      // The footers of a data set are mostly of one size.
      const size_t last = f ? footers[f - 1].length : 60 << 10;
      const auto input = queue.Next(last + last / 8);
      footers[f] = reader.Read(*input);
      files.emplace_back(input->path(), input->version());
    }
    std::vector<TableFile> table_files;
    for (size_t f = 0; f < files.size(); ++f)
      table_files.push_back(table ? TableFile{files[f].first, &inputs[f].values, inputs[f].field_ids.get(), f} : TableFile{files[f].first});
    const auto& filename = options.filename_column;
    // The columns behind those of the files, and the values that each file has for them.
    FolderColumns behind;
    if (options.hive_partitioning) {
      std::vector<std::string_view> paths;
      for (size_t f = 0; f < inputs.size(); ++f) paths.push_back(inputs[f].path.empty() ? std::string_view(files[f].first) : inputs[f].path);
      behind = ColumnsOfFolders(paths, options.union_by_name);
    }
    const auto folders = behind.fields.size();
    const auto is_folder = [&](const auto& column) {
      const auto same = [&](const Field& field) { return FoldAscii(field.name) == FoldAscii(column.name); };
      return std::ranges::any_of(std::span(behind.fields).first(folders), same);
    };
    behind.values.resize(inputs.size());
    if (!filename.empty()) {
      behind.fields.push_back({filename, Type::Utf8, false});
      for (size_t f = 0; f < inputs.size(); ++f) behind.values[f].push_back(Value::Utf8(inputs[f].path));
    }
    const auto decode = [&](std::vector<Footer> some, std::optional<std::vector<std::string>> names, const TableColumns* as,
                            bool each_whole = false) {
      const bool more = !behind.fields.empty() && !each_whole;
      for (size_t f = 0; f < files.size(); ++f) table_files[f].behind = more ? &behind.values[f] : nullptr;
      return DecodeFooters(std::move(some), std::move(names), ledger, share, as, table_files, options.binary_as_string, each_whole,
                           more ? std::span<const Field>(behind.fields) : std::span<const Field>{});
    };
    std::vector<FileMetadata> decoded;
    // The types and rules for NULL of all files. False if a column has none for all. `noted` has the same types, but lengths of time
    // where any file has them. Those with two units have no type, whatever stands between them.
    const auto join = [&](const TableColumns* as) {
      data.schema = as ? as->schema() : decoded.front().schema;
      data.unread = as ? nullptr : decoded.front().unread;
      if (as) for (const auto& field : std::span(decoded.front().schema.fields).last(behind.fields.size())) data.schema.fields.push_back(field);
      std::vector<Type> noted;
      for (const auto& field : data.schema.fields) noted.push_back(field.type);
      std::shared_ptr<UnreadColumns> merged_unread;
      for (const auto& file : decoded) {
        if (!as) {
          if (bool(data.unread) != bool(file.unread)) return false;
          if (data.unread) {
            if (data.unread->size() != file.unread->size()) return false;
            for (size_t u = 0; u < data.unread->size(); ++u) {
              const auto& cur = (*data.unread)[u];
              const auto& other = (*file.unread)[u];
              if (cur.place != other.place || cur.name != other.name || cur.type != other.type) return false;
              if (!cur.nullable && other.nullable) {
                if (!merged_unread) {
                  merged_unread = std::make_shared<UnreadColumns>(*data.unread);
                  data.unread = merged_unread;
                }
                (*merged_unread)[u].nullable = true;
              }
            }
          }
        }
        for (size_t c = 0; c < data.schema.fields.size(); ++c) {
          auto& field = data.schema.fields[c];
          const auto& other = file.schema.fields[c];
          field.nullable |= other.nullable;
          if (field.type == other.type && noted[c] == other.type) continue;
          auto type = TypeForBoth(field.type, other.type), length = TypeForBoth(noted[c], other.type, true);
          if (!type || !length) return false;
          field.type = std::move(*type);
          noted[c] = std::move(*length);
        }
      }
      return true;
    };
    std::exception_ptr differs;
    const bool compare = !table && (files.size() > 1 || folders);  // Files with the same columns need no more than this first look.
    try {
      decoded = decode(compare ? footers : std::move(footers), columns, table);
    } catch (const EngineError& error) {
      if (!compare || (error.code() != ErrorCode::Invalid && error.code() != ErrorCode::NotImplemented)) throw;
      differs = std::current_exception();
    }
    // The value of a folder comes before a column of the files with its name.
    const auto has_folder = [&] {
      const auto& first = decoded.front();
      return std::ranges::any_of(std::span(first.schema.fields).first(first.schema.fields.size() - behind.fields.size()), is_folder) ||
             (first.unread && std::ranges::any_of(*first.unread, is_folder));
    };
    if (differs || (folders && !table && has_folder()) || !join(table)) {
      if (!compare) throw EngineError(ErrorCode::Internal, "a Parquet file does not have the types of its table");
      decoded.clear();
      auto whole = decode(footers, std::nullopt, nullptr, true);
      if (folders) {
        // A NULL for the folder would hide what the file has.
        for (const auto& [name, f] : behind.without) {
          const auto same = [&](const auto& column) { return FoldAscii(column.name) == FoldAscii(name); };
          if (std::ranges::any_of(whole[f].schema.fields, same) || (whole[f].unread && std::ranges::any_of(*whole[f].unread, same)))
            throw EngineError(ErrorCode::Invalid, "hive_partitioning: '" + name + "' is a folder in the path of some files, and a column in '" + files[f].first + "', whose path does not have it");
        }
        for (auto& file : whole) RemoveColumns(file, is_folder);
      }
      auto common = Compare(whole, table_files, columns, options.union_by_name, differs);
      std::vector<std::string> names;
      for (const auto& column : common.columns) names.push_back(column.name);
      std::optional<TableColumns> all;
      if (options.union_by_name) all = TableColumns::OfFiles(std::move(common.columns), ledger);
      for (size_t f = 0; f < files.size(); ++f) table_files[f].names = &common.names[f];
      decoded = decode(std::move(footers), std::move(names), all ? &*all : nullptr);
      if (!join(all ? &*all : nullptr)) throw EngineError(ErrorCode::Internal, "Parquet files have other types than before");
      data.unread = columns || common.left_out.empty() ? nullptr : std::make_shared<const UnreadColumns>(std::move(common.left_out));
    }
    if (!filename.empty()) {
      const auto check = [&](const std::string& column) {
        if (FoldAscii(column) == FoldAscii(filename))
          throw EngineError(ErrorCode::Invalid, "the column for the names of the files cannot be '" + filename + "', because the files have a column '" +
                                                    column + "'. Give it another name, as in filename => 'path'");
      };
      for (size_t c = 0; c + 1 < data.schema.fields.size(); ++c) check(data.schema.fields[c].name);
      if (data.unread) for (const auto& column : *data.unread) check(column.name);
    }
    parts.reserve(inputs.size());
    uint64_t ordinal = 0;
    for (size_t f = 0; f < files.size(); ++f) {
      auto& part = decoded[f];
      // The readers give the type of the scan. How deep a value inside of a nested column is stays with the file.
      for (size_t c = 0; c < data.schema.fields.size(); ++c)
        if (auto& type = part.schema.fields[c].type; !type.is_nested()) type = data.schema.fields[c].type;
      for (auto& group : part.groups) {
        if (uint64_t(group.rows) > UINT64_MAX - ordinal)
          throw EngineError(ErrorCode::Invalid, "multi-file Parquet row count overflow");
        group.ordinal = ordinal;
        ordinal += group.rows;
        group.file_index = parts.size();
        data.groups.push_back(std::move(group));
      }
      parts.push_back(std::make_unique<Partition>(std::move(files[f].first), files[f].second, inputs[f].file, std::move(part)));
    }
  }

  // As if the file did not have them. Only for CompareFiles().
  static void RemoveColumns(FileMetadata& file, const auto& removed) {
    const auto places = PlacesOfOthers(file.unread.get(), file.schema.fields.size());
    std::vector<size_t> gone;
    for (size_t c = places.size(); c-- > 0;) {
      if (!removed(file.schema.fields[c])) continue;
      gone.push_back(places[c]);
      file.schema.fields.erase(file.schema.fields.begin() + c);
      file.encodings.erase(file.encodings.begin() + c);
    }
    if (!file.unread) return;
    UnreadColumns unread;
    for (const auto& column : *file.unread) (removed(column) ? (void)gone.push_back(column.place) : unread.push_back(column));
    for (auto& column : unread) column.place -= std::ranges::count_if(gone, [&](size_t place) { return place < column.place; });
    file.unread = std::make_shared<const UnreadColumns>(std::move(unread));
  }

  // What the files have in common, or those of `columns`. `differs` is why they are not all the same, if there is an error for that.
  static CommonColumns Compare(const std::vector<FileMetadata>& whole, std::span<const TableFile> files,
                               const std::optional<std::vector<std::string>>& columns, bool union_by_name, const std::exception_ptr& differs) {
    std::vector<std::string_view> names;
    for (const auto& file : files) names.push_back(file.name);
    auto common = CompareFiles(whole, names, union_by_name);
    if (!columns) return common;
    CommonColumns chosen;
    chosen.names.resize(files.size());
    for (const auto& name : *columns) {
      const auto same = [&](const auto& column) { return column.name == name; };
      if (const auto bad = std::ranges::find_if(common.left_out, same); bad != common.left_out.end()) throw EngineError(bad->code, bad->why);
      const auto found = std::ranges::find_if(common.columns, same);
      if (found == common.columns.end()) {
        if (differs) std::rethrow_exception(differs);
        throw EngineError(ErrorCode::Invalid, "unknown Parquet column: " + name);
      }
      if (std::ranges::any_of(chosen.columns, same)) throw EngineError(ErrorCode::Invalid, "duplicate Parquet column: " + name);
      chosen.columns.push_back(*found);
      for (size_t f = 0; f < files.size(); ++f) chosen.names[f].push_back(common.names[f][found - common.columns.begin()]);
    }
    return chosen;
  }

  // The same with a column for each field, see ScanPlan::WithFields.
  BoundMetadata(const BoundMetadata& all, std::span<const FieldPath> fields) : data(all.data) {
    const auto& schema = all.data.schema;
    const auto refer = [&](RowGroup& group, const FileLayout& layout) {
      group.footer = layout.columns.get();
      for (size_t c = schema.fields.size(); c < layout.schema.fields.size() && !group.indexed; ++c)
        group.indexed = group.Indexes(c).offsets.length > 0;
    };
    if (all.parts.empty()) {
      static_cast<FileLayout&>(data) = parquet_scan::WithFields(all.data, fields, schema);
      for (auto& group : data.groups) refer(group, data);
      return;
    }
    for (const auto& field : fields) data.schema.fields.push_back(ColumnOf(field, schema));
    parts.reserve(all.parts.size());
    for (const auto& part : all.parts)
      parts.push_back(std::make_unique<Partition>(*part, parquet_scan::WithFields(part->layout, fields, schema)));
    for (auto& group : data.groups) refer(group, parts[group.file_index]->layout);
  }

  // The same with fewer fields in its nested columns, see ScanPlan::WithParts.
  BoundMetadata(const BoundMetadata& all, std::span<const Parts> of_columns) : data(all.data) {
    if (all.parts.empty()) {
      static_cast<FileLayout&>(data) = parquet_scan::WithParts(all.data, of_columns);
      for (auto& group : data.groups) group.footer = data.columns.get();
      return;
    }
    for (size_t c = 0; c < of_columns.size(); ++c) data.schema.fields[c].type = Narrowed(data.schema.fields[c].type, of_columns[c]);
    parts.reserve(all.parts.size());
    for (const auto& part : all.parts) parts.push_back(std::make_unique<Partition>(*part, parquet_scan::WithParts(part->layout, of_columns)));
    for (auto& group : data.groups) group.footer = parts[group.file_index]->layout.columns.get();
  }

  FileMetadata data;
  std::vector<std::unique_ptr<Partition>> parts;
};

struct PageReuse {
  const LocalFile* complete_probe = nullptr;
  std::once_flag opened;
  std::optional<DecodedPages> pages;
  std::optional<SelectedRows> rows;
};

struct CoveringRange {
  size_t column;
  int64_t low, high;
  std::atomic<size_t> remaining;
  ScanPlan::PublishRange publish;
};

// Without an offset index every reader of a row group walks over the headers of the
// pages before its own. Bound these reads even for a single very large row group.
constexpr size_t kUnindexedReaders = 8;

class Plan final : public ScanPlan {
 public:
  Plan(std::shared_ptr<File> input, std::shared_ptr<MemoryLedger> ledger,
       const std::optional<std::vector<std::string>>& columns, const Share& share, bool binary_as_string)
      : Plan(input, std::make_shared<BoundMetadata>(*input, ledger, columns, share, binary_as_string)) {}
  Plan(const std::vector<ScanFile>& files, std::shared_ptr<MemoryLedger> ledger,
       std::optional<std::vector<std::string>> columns, const Share& share, const TableColumns* table, const FileScanOptions& options)
      : bound(std::make_shared<BoundMetadata>(files, ledger, std::move(columns), share, table, options)),
        metadata(bound->data) {}
  // Over metadata that was read before. A scan of several files has no file here.
  Plan(std::shared_ptr<File> input, std::shared_ptr<const BoundMetadata> bound)
      : file(std::move(input)), bound(std::move(bound)), metadata(this->bound->data) {
    if (const auto* local = dynamic_cast<const LocalFile*>(file.get()))
      path = PathText(std::filesystem::absolute(PathFromText(std::string(local->path()))));
  }

  Plan(const Plan& other, std::shared_ptr<const BoundMetadata> bound)
      : file(other.file), path(other.path), range_rows(other.range_rows), bound(std::move(bound)),
        reads_host_files(other.reads_host_files), metadata(this->bound->data), hidden(other.hidden) {}

  const FileLayout& Layout(const RowGroup& group) const {
    return file ? static_cast<const FileLayout&>(metadata) : bound->parts[group.file_index]->layout;
  }

  std::pair<std::shared_ptr<ScanPlan>, std::shared_ptr<ScanPlan>>
  ReusePagesWith(const ScanPlan& next, bool complete_semi_probe) const override {
    const auto* peer = dynamic_cast<const Plan*>(&next);
    if (!peer || positions || peer->positions || std::ranges::any_of(schema().fields, [](const auto& f) { return f.type.is_nested(); }) ||
        std::ranges::any_of(peer->schema().fields, [](const auto& f) { return f.type.is_nested(); })) return {};
    const auto* first = dynamic_cast<const LocalFile*>(file.get());
    const auto* second = dynamic_cast<const LocalFile*>(peer->file.get());
    if (!first || !second || !first->SameFile(*second)) return {};
    // The second scan can take over the rows that the first one has selected.
    if (hidden != peer->hidden && (!hidden || !peer->hidden || !(*hidden == *peer->hidden))) return {};
    std::vector<bool> common;
    for (const auto& field : schema().fields)
      common.push_back(std::ranges::find(peer->schema().fields, field) != peer->schema().fields.end());
    if (std::ranges::none_of(common, [](bool found) { return found; })) return {};
    auto writer = std::make_shared<Plan>(*this);
    auto reader = std::make_shared<Plan>(*peer);
    writer->reuse = reader->reuse = std::make_shared<PageReuse>();
    if (complete_semi_probe) writer->reuse->complete_probe = first;
    writer->save_pages = true;
    writer->cached_columns = std::move(common);
    return {std::move(writer), std::move(reader)};
  }
  std::shared_ptr<ScanPlan> ObserveCoveringRange(size_t key, size_t contexts, const ScanPlan& probe,
                                                size_t probe_key, PublishRange publish) const override {
    if (positions || hidden || metadata.groups.empty() || metadata.groups.size() > contexts || schema().fields.size() < 2) return {};
    int64_t low = 0, high = 0;
    for (size_t i = 0; i < metadata.groups.size(); ++i) {
      const auto& group = metadata.groups[i];
      const auto bounds = IntegerBounds(group.Column(key), Layout(group).encodings[key], metadata.schema.fields[key].type);
      // Statistics nominate a short run of contiguous groups. Release requires
      // proof from the data and definition levels of every group.
      if (!bounds || group.rows <= 0 || group.rows > 131072 ||
          Int128(bounds->second) - bounds->first + 1 != group.rows ||
          (i && Int128(high) + 1 != bounds->first)) return {};
      if (!i) low = bounds->first;
      high = bounds->second;
    }
    RuntimeFilter bounds(low, high, 0, 0, std::pmr::null_memory_resource());
    if (probe.NeedsRuntimeFilter(probe_key, bounds)) return {};
    auto observed = std::make_shared<Plan>(*this);
    observed->coverage = std::make_shared<CoveringRange>(
        key, low, high, metadata.groups.size(), std::move(publish));
    return observed;
  }
  const Schema& schema() const override { return metadata.schema; }
  std::shared_ptr<const UnreadColumns> unread() const override { return metadata.unread; }
  const char* ProfileName() const override { return "ParquetScan"; }
  bool ReadsHostFiles() const override { return reads_host_files; }
  bool CountsReaders() const override { return true; }
  size_t HostGroups(std::span<const std::shared_ptr<const BoundExpr>> predicates, size_t most) const override {
    if (!reads_host_files) return 0;
    std::vector<size_t> columns(metadata.schema.fields.size());
    std::iota(columns.begin(), columns.end(), size_t{0});
    size_t found = 0;
    for (size_t g = 0; g < metadata.groups.size() && found < most; ++g) {
      const auto& group = metadata.groups[g];
      found += VisibleRows(group) && IsHostFile(file ? file.get() : bound->parts[group.file_index]->file.get()) &&
               (predicates.empty() || MayMatch(Layout(group), group, columns, predicates));
    }
    return found;
  }
  // Adds the most that a reader holds for one column of a row group, other than
  // the text it decodes. False if the file does not tell.
  bool AddReader(WorkingBound& bytes, WorkingBound& pages, uint64_t& brotli, const RowGroup& group, size_t c) const {
    const auto& column = group.Column(c);
    if (column.external || column.encrypted || !column.supported_encoding ||
        column.values != group.rows || column.length < 0 || column.uncompressed_bytes < 0 ||
        column.codec == Codec::Unsupported) return false;
    // A page takes more room once its values are converted, and how much depends on its encoding.
    if (const auto& encoding = Layout(group).encodings[c]; encoding.stored || encoding.fixed) return false;
    // A dictionary, current page, read-ahead window and pending replacement
    // can coexist. A published batch can also lease its entire input page.
    pages.Add(column.length, 4);
    pages.Add(column.uncompressed_bytes, 4);
    if (const auto type = metadata.schema.fields[c].type; type.has_byte_offsets()) {
      // Dictionary entries each occupy at least a four-byte PLAIN length.
      bytes.Add(column.uncompressed_bytes / 4, 3 * sizeof(StringValue) + sizeof(int32_t));
      bytes.Add(group.rows, sizeof(StringValue) + 5 * sizeof(int32_t) + type.offset_width() + 2);
    } else {
      // Two published/active batches and the decoder's replacement.
      bytes.Add(std::min<int64_t>(32768, group.rows), 3 * (sizeof(Int128) + 1));
    }
    if (column.codec == Codec::Gzip) bytes.Add(2, sizeof(parquet_gzip::Decoder));
    if (column.codec == Codec::Brotli) {
      bytes.Add(2, sizeof(parquet_brotli::Decoder));
      brotli = std::max(brotli, parquet_brotli::WorkspaceBound(column.uncompressed_bytes));
    }
    bytes.Add(3, sizeof(ColumnCursor) + 2 * sizeof(Column));
    return true;
  }
  // One decoder per context. Its scratch and level buffers survive group changes.
  static size_t ReaderScratchBytes() {
    return ZSTD_estimateDCtxSize() + 32768 * (sizeof(int16_t) + 3 * sizeof(uint32_t));
  }
  // Whether the file does not have the column, and all rows share its value.
  static bool SharesValue(const RowGroup& group, size_t c) {
    const auto* made_up = group.MadeUp(c);
    return made_up && made_up->constant();
  }
  // About what some columns of a row group take once they are decoded. None of them may be nested.
  uint64_t DecodedBytes(const RowGroup& group, std::span<const size_t> columns) const {
    WorkingBound bytes(UINT64_MAX);
    for (auto c : columns) {
      if (SharesValue(group, c)) continue;
      const auto& type = metadata.schema.fields[c].type;
      if (type.has_byte_offsets()) {
        const auto column = group.Column(c);
        bytes.Add(static_cast<uint64_t>(std::max<int64_t>(Layout(group).encodings[c].fixed ? column.logical_string_bytes : column.uncompressed_bytes, 0)));
      }
      bytes.Add(group.rows, type.has_byte_offsets() ? type.offset_width() : (ValueBitWidth(type) + 7) / 8);
    }
    return bytes.bytes();
  }
  // How many pages with values a column has that is not nested, or 0 if the file does not tell. Without a count in the footer, the
  // index tells about how many there are. An entry takes up to 18 bytes, and some more if a writer adds the size of the strings.
  int64_t DataPages(const RowGroup& group, const ColumnRange& column) const {
    if (column.data_pages) return column.data_pages;
    return group.indexed && column.offset_index.valid(Layout(group).footer_start) ? column.offset_index.length / 18 : 0;
  }
  // What the levels of a leaf of a nested column take, for a piece of `rows` rows and the page where it ends: for each of the lists and
  // structs around the leaf, whether a row is there, and where the items of a list begin. And the levels of the page say where each item
  // belongs. Nobody knows how many lists there are inside of others: at most one for each item.
  double PlacesOf(const RowGroup& group, size_t c, size_t leaf, double rows, double items, double pages) const {
    const auto* type = &Layout(group).schema.fields[c].type;
    const double page = items / pages, more = items / static_cast<double>(std::max<int64_t>(group.rows, 1)) * rows;
    double bytes = 2 * sizeof(int16_t) * page;
    for (const auto child : Layout(group).leaves[c][leaf].path.children) {
      const bool list = type->has_list_offsets();
      bytes += (list ? sizeof(int64_t) + 1 : 1) * (rows + page);
      if (list) rows = std::max(rows, more);
      type = &type->fields()[child].type;
    }
    return bytes;
  }
  // About how many rows a piece of a nested column has. See NestedReader.
  double RowsOfPiece(const RowGroup& group, size_t c, const std::vector<ColumnRange>& ranges) const {
    double bytes = 0;
    for (size_t i = 0; i < ranges.size(); ++i) bytes += LeafBytes(Layout(group).leaves[c][i], ranges[i]);
    const auto each = bytes / static_cast<double>(std::max<int64_t>(group.rows, 1));
    const auto& limits = NestedPieces();
    const auto most = static_cast<double>(std::min(group.rows, limits.rows.load(std::memory_order_relaxed)));
    return std::max(std::min(each > 0 ? static_cast<double>(limits.bytes.load(std::memory_order_relaxed)) / each : most, most), 1.0);
  }
  // About what a reader holds while it goes through a part of a row group with so many rows: of each column a page and
  // the values of a batch, and the dictionary. A batch ends with the first page that does. That page is gone before the next
  // column needs one, and those of the columns with larger pages stay. The first `early` columns are read for the conditions,
  // and only their own pages limit such a batch. The others then get it in parts if their pages are smaller.
  // A nested column comes in pieces, and each of its leaves keeps its page from one piece to the next.
  ReaderNeeds ReaderBytes(const RowGroup& group, std::span<const size_t> columns, size_t early, uint64_t rows) const {
    const auto positive = [](int64_t n) { return static_cast<double>(std::max<int64_t>(n, 0)); };
    const auto all = static_cast<double>(std::max<int64_t>(group.rows, 1));
    // A page takes `growth` times as much once its values are converted. Each column is read from the footer once: to decode its entry
    // takes longer than all of this.
    struct Seen { ColumnRange column; double pages, width; bool text; double growth, nested; };
    double bytes = 0, largest = 0, passing = 0, texts = 0, parts = 0, places = 0;
    std::vector<Seen> seen;
    const auto visit = [&](const ColumnRange& column, double pages, size_t width, bool text, double growth, double nested = 0) { seen.push_back({column, pages, static_cast<double>(width), text, growth, nested}); };
    auto batch = static_cast<double>(std::min<uint64_t>(rows, 32768));
    const auto look = [&](std::span<const size_t> of) {
      seen.clear();
      for (const auto c : of) {
        if (SharesValue(group, c)) continue;
        const auto& type = metadata.schema.fields[c].type;
        if (type.is_nested()) {
          const auto& leaves = Layout(group).leaves[c];
          const auto ranges = group.Nested(c);
          const auto piece_rows = RowsOfPiece(group, c, ranges);
          batch = std::min(batch, piece_rows);
          for (size_t i = 0; i < ranges.size(); ++i) {
            const auto pages = std::max(positive(ranges[i].data_pages), 1.0);
            // The values of this leaf in a piece. They come in several parts, which are there until all of them have been copied to one place.
            const auto values = LeafBytes(leaves[i], ranges[i]) / all * piece_rows;
            visit(ranges[i], pages, 0, false, 1.0, std::max(values, 1.0));
            parts = std::max(parts, values);
            places += PlacesOf(group, c, i, piece_rows, positive(ranges[i].values), pages);
          }
        } else {
          const auto& encoding = Layout(group).encodings[c];
          const auto growth = encoding.fixed ? (sizeof(uint32_t) + double(encoding.fixed_length())) / encoding.fixed : 1;
          const auto column = group.Column(c);
          visit(column, std::max(static_cast<double>(DataPages(group, column)), 1.0),
                type.has_byte_offsets() ? type.offset_width() : (ValueBitWidth(type) + 7) / 8, type.has_byte_offsets(), growth);
        }
      }
    };
    double zstd = 0, brotli = 0, gzip = 0;  // The working memory of these. All columns share the first one.
    early = std::min(early, columns.size());
    for (const auto of : {columns.first(early), columns.subspan(early)}) {
      look(of);
      for (const auto& [column, pages, width, text, growth, nested] : seen) if (!nested) batch = std::min(batch, all / pages);
      for (const auto& [column, pages, width, text, growth, nested] : seen) {
        const auto stored = positive(column.length), size = growth * std::max(stored, positive(column.uncompressed_bytes));
        const auto dictionary = stored ? size * std::min(positive(column.dictionary_bytes) / stored, 1.0) : 0;
        const auto page = (size - dictionary) / pages;
        // The page as it is in the file. The next read takes the same buffer if that is large enough, so the one that a dictionary
        // came in stays for the whole row group.
        if (column.codec != Codec::Uncompressed) {
          const auto coded = std::min(positive(column.dictionary_bytes), stored);
          bytes += std::min(std::max((stored - coded) / pages, coded) + PageInput::kLookahead, stored);
        }
        if (column.codec == Codec::Zstd) zstd = static_cast<double>(ZSTD_estimateDCtxSize());
        if (column.codec == Codec::Gzip) gzip += sizeof(parquet_gzip::Decoder);
        if (column.codec == Codec::Brotli) brotli += sizeof(parquet_brotli::Decoder) + std::min(3 * size / pages, 24.0 * (1 << 20));
        if (nested || all / pages > batch) bytes += page;
        else largest = std::max(largest, page);
        // Two batches exist while the stage after this one works on the first.
        const auto values = nested ? nested : batch * width;
        bytes += dictionary + 2 * values;
        passing += values;
        if (text) texts += (column.logical_string_bytes >= 0 ? positive(column.logical_string_bytes) : size) / all * batch;
      }
    }
    // A damaged footer can say anything.
    bytes += texts + largest + parts + places + zstd + gzip + brotli;
    const auto whole = [](double n) { return static_cast<uint64_t>(std::min(n, 1e15)); };
    return {whole(bytes), whole(passing), whole(passing + texts), std::max<uint64_t>(whole(batch), 1)};
  }
  // What decides how far some columns of a row group can be divided. Two parts decompress the page at the
  // boundary between them, and each part decodes the dictionaries again.
  struct Paging {
    uint64_t pages;         // Of a column, on average weighted by size. One that does not tell counts as one page.
    uint64_t stored;        // The bytes of all pages, without compression.
    uint64_t dictionaries;  // The bytes of the dictionaries among them.
    uint64_t values;        // The bytes of the values once they are decoded.
    bool indexed;           // Whether each reader finds its pages without a walk over the ones before.
  };
  Paging PagingOf(const RowGroup& group, std::span<const size_t> columns) const {
    const auto end = Layout(group).footer_start;
    WorkingBound stored(UINT64_MAX), at_boundary(UINT64_MAX), values(UINT64_MAX), dictionaries(UINT64_MAX);
    bool indexed = group.indexed;
    for (auto c : columns) {
      if (group.MadeUp(c)) continue;  // Its pages are made for each part.
      const auto column = group.Column(c);
      const auto size = static_cast<uint64_t>(std::max<int64_t>(column.uncompressed_bytes, 0));
      stored.Add(size);
      at_boundary.Add(size / std::max<int64_t>(DataPages(group, column), 1));
      indexed = indexed && column.offset_index.valid(end);
      const auto& type = metadata.schema.fields[c].type;
      const bool text = type.has_byte_offsets(), known = !text || column.logical_string_bytes >= 0;
      values.Add(group.rows, text ? type.offset_width() : (ValueBitWidth(type) + 7) / 8);
      if (text) values.Add(known ? static_cast<uint64_t>(column.logical_string_bytes) : size);
      // The footer has the size of the compressed one. If it says nothing about the texts, all may be dictionary.
      if (column.dictionary_bytes)
        dictionaries.Add(static_cast<uint64_t>(static_cast<double>(size) * column.dictionary_bytes / std::max<int64_t>(column.length, 1)));
      else if (!known) dictionaries.Add(size);
    }
    return {stored.bytes() / std::max<uint64_t>(at_boundary.bytes(), 1), stored.bytes(), dictionaries.bytes(), values.bytes(), indexed};
  }
  // How many parts to read a row group in if one context may read `part_bytes` ahead. As few as possible, since
  // parts repeat work. All pages at boundaries together may take a third of what the row group takes, if pages are of
  // average size. So one with a page or two for each column stays whole, and so does one that does not tell how many
  // it has. Half would cost a text column with two pages 1.6 times the CPU time for nothing, and a quarter gains less
  // with pages of 1 MiB. A byte of a dictionary takes several times as long as one of the values. So each further part
  // needs eight times as many of these. With 16 times as many, two parts took up to 1.4 times the CPU time and gained
  // nothing, and with 23 they took half to two thirds of the time.
  // With two contexts, one reads and the caller keeps the other core busy. Parts were 3 % to 7 % slower then.
  // `located` says that the places of the pages are known although the file has no index of them.
  uint64_t PartsAhead(const RowGroup& group, std::span<const size_t> columns, uint64_t part_bytes, size_t contexts, bool located = false) const {
    if (group.rows <= range_rows || contexts <= 2) return 1;
    const auto by_bytes = 1 + (DecodedBytes(group, columns) - 1) / part_bytes;
    if (by_bytes == 1) return 1;
    const auto paging = PagingOf(group, columns);
    const auto values = paging.values / std::max<uint64_t>(paging.dictionaries, 1);
    if (values < 20) return 1;
    const auto parts = std::min({by_bytes, 1 + (uint64_t(group.rows) - 1) / range_rows, 1 + paging.pages / 3, 1 + values / 8});
    return paging.indexed || located ? parts : std::min<uint64_t>(parts, kUnindexedReaders);
  }
  // How many parts contexts may share a row group in. A part has 65,536 rows, or fewer if it still has `part_bytes`,
  // because few rows can be much work, as with long strings. There are never more of these than the columns have
  // pages, or each of them would decompress everything. Each part decodes the dictionaries again. So they do not
  // count for its bytes, and it has at least as many as they. With twice as many, one row group with dictionaries of
  // 3 MiB kept two parts, and the query waited for these.
  uint64_t PartsShared(const RowGroup& group, std::span<const size_t> columns, uint64_t part_bytes, bool located = false) const {
    const auto by_rows = 1 + (uint64_t(group.rows) - 1) / range_rows;
    const auto parts = group.indexed || located ? by_rows : std::min<uint64_t>(by_rows, kUnindexedReaders);
    if (part_bytes == UINT64_MAX) return parts;
    const auto paging = PagingOf(group, columns);
    const auto by_bytes = (paging.stored - std::min(paging.stored, paging.dictionaries)) / std::max(part_bytes, paging.dictionaries);
    const auto most = std::min<uint64_t>(paging.pages, group.rows);
    return std::max(parts, std::min({by_bytes, most, paging.indexed || located ? UINT64_MAX : uint64_t{kUnindexedReaders}}));
  }
  // The bytes for PartsShared. Each reader holds whole pages, so with less memory only the rows count. A fetch reads
  // few rows of each page, whatever the size. An application that reads its files itself gets no further requests.
  uint64_t SharedPartBytes(uint64_t limit, size_t contexts) const {
    const bool by_bytes = !positions && !reads_host_files && limit / contexts >= ReadAheadSettings().query_bytes;
    return by_bytes ? ReadAheadSettings().part_bytes.load() : UINT64_MAX;
  }
  uint64_t ReductionWorkingBytes(const ScanProjection& projection, std::size_t contexts,
                                 uint64_t cap) const override {
    if (positions) return cap;
    const auto& eager = projection.filtering ? projection.filters : projection.outputs;
    auto selected = eager;
    for (auto c : projection.outputs)
      if (std::find(selected.begin(), selected.end(), c) == selected.end()) selected.push_back(c);
    WorkingBound total(cap);
    total.Add(parquet_scan::ReductionWorkingBytes(*this, selected, eager.size(),
                                                projection.outputs.size(), contexts, cap));
    total.Add(contexts, sizeof(Context) + sizeof(RangeBoundary));
    total.Add(selected.size(), 3 * sizeof(std::size_t));
    total.Add(projection.outputs.size(), 3 * sizeof(std::size_t));
    return total.bytes();
  }
  bool HasDisjointKeyInteriors(size_t column) const override {
    if (positions) return false;
    const auto type = schema().fields[column].type;
    if (type != Type::Int32 && type != Type::Int64) return false;
    std::optional<int64_t> previous;
    for (const auto& group : metadata.groups) {
      const auto& key = group.Column(column);
      if (!key.exact_bounds || key.null_count != 0) return false;
      const auto bounds = IntegerBounds(key, Layout(group).encodings[column], metadata.schema.fields[column].type);
      if (!bounds || (previous && bounds->first < *previous)) return false;
      previous = bounds->second;
    }
    return true;
  }
  size_t SampleKeyBounds(size_t column, std::span<int64_t> sample) const override {
    const auto groups = std::min(sample.size() / 2, metadata.groups.size());
    if (groups < 8) return 0;
    size_t n = 0;
    for (size_t i = 0; i < groups; ++i) {
      const auto& group = metadata.groups[i * (metadata.groups.size() - 1) / (groups - 1)];
      const auto bounds = IntegerBounds(group.Column(column), Layout(group).encodings[column], metadata.schema.fields[column].type);
      // Overlapping group ranges repeatedly sample the same extremes.
      if (!bounds || bounds->first == bounds->second || (n && bounds->first < sample[n - 1])) return 0;
      sample[n++] = bounds->first;
      sample[n++] = bounds->second;
    }
    return n;
  }
  bool NeedsRuntimeFilter(size_t column, const RuntimeFilter& filter) const override {
    if (positions) return false;
    for (const auto& group : metadata.groups) {
      const auto bounds = IntegerBounds(group.Column(column), Layout(group).encodings[column], metadata.schema.fields[column].type);
      if (!bounds || !filter.covers(bounds->first, bounds->second)) return true;
    }
    return false;
  }
  std::optional<std::pair<int64_t, int64_t>> LateFilterBounds(size_t column) const override {
    if (positions || coverage || reuse) return {};
    std::optional<std::pair<int64_t, int64_t>> result;
    for (const auto& group : metadata.groups) {
      if (!group.rows) continue;
      const auto& key = group.Column(column);
      const auto bounds = IntegerBounds(key, Layout(group).encodings[column], metadata.schema.fields[column].type);
      if (!bounds || key.null_count != 0) return {};
      result = result ? std::pair(std::min(result->first, bounds->first), std::max(result->second, bounds->second)) : *bounds;
    }
    return result;
  }
  std::optional<uint64_t> LargestReadBytes(const ScanProjection& projection, uint64_t cap) const override {
    if (positions || coverage || reuse) return {};
    auto selected = projection.outputs;
    for (auto c : projection.filters)
      if (std::ranges::find(selected, c) == selected.end()) selected.push_back(c);
    uint64_t largest = 0, brotli = 0;
    for (const auto& group : metadata.groups) {
      WorkingBound bytes(cap), pages(cap);
      for (size_t c : selected) {
        if (schema().fields[c].type.is_nested() || !AddReader(bytes, pages, brotli, group, c)) return {};
        if (!group.indexed) continue;
        const auto& indexes = group.Indexes(c);
        if (indexes.offsets.valid(Layout(group).footer_start)) bytes.Add(indexes.offsets.length, 40);
        if (indexes.bounds.valid(Layout(group).footer_start)) bytes.Add(indexes.bounds.length);
      }
      bytes.Add(pages.bytes());
      largest = std::max(largest, bytes.bytes());
    }
    WorkingBound total(cap);
    total.Add(ReaderScratchBytes());
    total.Add(brotli);
    total.Add(largest);
    return total.bytes();
  }
  void DropSettled(std::vector<std::shared_ptr<const BoundExpr>>& predicates) const override {
    const auto& groups = metadata.groups;
    std::vector<size_t> identity(metadata.schema.fields.size());
    for (size_t c = 0; c < identity.size(); ++c) identity[c] = c;
    // Two conditions that contradict each other need no file at all, but only together.
    ScanProjection whole{true, identity};
    whole.predicates = predicates;
    if (ContradictoryRanges(whole)) return;
    // The condition that excludes a row group, once it is known.
    std::vector<std::optional<const BoundExpr*>> excluding(groups.size());
    for (size_t i = predicates.size(); i--;) {
      const auto* condition = predicates[i].get();
      const auto negation = Negation(predicates[i]);
      if (!negation) continue;
      auto others = predicates;
      others.erase(others.begin() + i);
      const auto settled = [&](size_t g) {
        const auto& group = groups[g];
        if (group.rows <= 0) return true;
        const auto& layout = Layout(group);
        if (!excluding[g]) excluding[g] = Excluding(layout, group, identity, predicates);
        const auto* reason = *excluding[g];
        if (reason == condition) reason = Excluding(layout, group, identity, others);
        return reason || NoneMatches(layout, group, identity, *negation);
      };
      size_t g = 0;
      while (g < groups.size() && settled(g)) ++g;
      if (g < groups.size()) continue;
      for (auto& reason : excluding) if (reason == condition) reason.reset();
      predicates = std::move(others);
    }
  }
  bool CanFetchPositions() const override { return !positions && !coverage && !reuse; }
  CheapReads CheapPositions(std::span<const std::shared_ptr<const BoundExpr>> predicates) const override {
    CheapReads out;
    out.end = AllRows();
    const auto survives = Survivors(predicates);
    for (size_t g = 0; g < metadata.groups.size(); ++g) {
      if (!survives[g]) continue;
      out.begins.push_back(metadata.groups[g].ordinal);
      out.rows += VisibleRows(metadata.groups[g]);
    }
    return out;
  }
  uint64_t NextVisible(uint64_t position) const override {
    if (!hidden) return position;
    auto at = hidden->From(position);
    return hidden->NextVisible(at, position);
  }
  std::vector<SomeOfFile> ReadSome(const std::vector<bool>& wanted, std::span<const std::shared_ptr<const BoundExpr>> predicates, uint32_t rows,
                                   uint64_t memory) const override {
    if (positions || coverage || reuse || hidden || reads_host_files || (file && file->IsSlow())) return {};
    CheckFile();
    const auto survives = Survivors(predicates);
    uint64_t all = 0, groups = 0;
    for (size_t g = 0; g < survives.size(); ++g)
      if (survives[g]) all += metadata.groups[g].rows, ++groups;
    // A page is unpacked as a whole, and some have a megabyte. If the first places take this much, they have to do. They are spread as far as all.
    constexpr uint64_t kPlaces = 8, kFewest = 4, kMostBytes = 4 << 20;
    constexpr std::array<uint64_t, kPlaces> order{0, 4, 2, 6, 1, 5, 3, 7};
    const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), memory);
    BudgetResource resource(budget);
    ZstdDecoder decoder(budget);
    std::pmr::vector<int16_t> levels(&resource);
    std::pmr::vector<uint32_t> indices(&resource);
    std::shared_ptr<LocalFile> opened;  // Of several files.
    size_t opened_index = SIZE_MAX;
    std::vector<SomeOfFile> out;
    // Several places can lie in one row group or one page, where the same rows would come again.
    struct Begun {
      size_t group;
      uint64_t row;
      size_t at;  // In `out`, if anything came of it.
    };
    std::vector<Begun> begun;
    const auto again = [&](size_t g, uint64_t row) {
      const auto one = std::ranges::find_if(begun, [&](const Begun& b) { return b.group == g && b.row == row; });
      if (one != begun.end() && one->at < out.size()) ++out[one->at].places;
      return one != begun.end();
    };
    for (uint64_t bytes = 0; const auto place : order) {
      if (!all) break;
      // The row in the middle of each eighth.
      uint64_t row = (2 * place + 1) * all / (2 * kPlaces);
      size_t g = 0;
      for (;; ++g) {
        if (!survives[g]) continue;
        if (row < static_cast<uint64_t>(metadata.groups[g].rows)) break;
        row -= metadata.groups[g].rows;
      }
      const auto& group = metadata.groups[g];
      const auto& layout = Layout(group);
      // To the middle of a row group it goes from page to page, and each can be a read from the disk. With enough groups their first rows do.
      if (groups >= kFewest) row = 0;
      row = std::min<uint64_t>(row, std::max<int64_t>(0, group.rows - rows));
      if (again(g, row) || (out.size() >= kFewest && bytes > kMostBytes)) continue;
      const File* input = file.get();
      if (!input) {
        const auto& part = *bound->parts[group.file_index];
        input = part.file.get();
        if (!input && opened_index != group.file_index) {
          opened = OpenPart(part);
          opened_index = group.file_index;
        }
        if (!input) input = opened.get();
      }
      SomeOfFile some{std::vector<Column>(wanted.size()), rows};
      std::vector<std::pair<size_t, ColumnCursor>> cursors;
      cursors.reserve(static_cast<size_t>(std::ranges::count(wanted, true)));
      bool whole = true;
      for (size_t c = 0; c < wanted.size(); ++c) {
        if (!wanted[c]) continue;
        const auto& field = layout.schema.fields[c];
        if (field.type.is_nested() || group.MadeUp(c)) return {};
        const auto column = group.Column(c);
        column.Validate(group.rows, layout.footer_start);
        auto& [pages, reader] = cursors.emplace_back(c, ColumnCursor{PageInput(budget, column.offset, column.length),
            ColumnReader(budget, decoder, field.type, layout.Definition(c), group.rows, column.codec, layout.encodings[c])}).second;
        if (row) {
          reader.StartAt(static_cast<int64_t>(row));
          pages.PutOffDictionary();
        }
        // The first column begins with its page, so that few rows have to be unpacked. The others follow it.
        const bool leads = cursors.size() == 1;
        for (bool there = false; !there;) {
          for (size_t quantum = 0; !reader.Prepare(pages, quantum);) {
            quantum = 0;
            if (pages.pending()) {
              const auto buffer = pages.read_buffer();
              input->Read(pages.read_offset(), buffer);
              bytes += buffer.size();
              pages.CompleteRead();
            } else {
              if (leads && reader.InPackedPage()) row -= static_cast<uint64_t>(reader.StayAtPage());
              if (!reader.UnpackStart(rows)) quantum = SIZE_MAX;
            }
          }
          if (leads && !reader.skipped()) row -= static_cast<uint64_t>(reader.StayAtPage());
          there = reader.SkipPrefix(levels, indices);
        }
        // Now it is known where the page begins, and so whether these rows were there before.
        if (leads) {
          if (again(g, row)) {
            whole = false;
            break;
          }
          begun.push_back({g, row, SIZE_MAX});
        }
        // All columns give the same rows. So the page that ends first limits them.
        some.rows = std::min(some.rows, reader.BatchSize());
      }
      if (!whole) continue;
      for (auto& [c, cursor] : cursors) {
        some.columns[c] = cursor.reader.Read(some.rows, levels);
        whole = whole && cursor.reader.ReadOnlyUnpacked();
      }
      if (!whole) continue;
      begun.back().at = out.size();
      out.push_back(std::move(some));
    }
    return out;
  }
  TextSize TextBytes(size_t column, std::span<const std::shared_ptr<const BoundExpr>> predicates) const override {
    TextSize all{0, true};
    const auto survives = Survivors(predicates);
    for (size_t g = 0; g < metadata.groups.size(); ++g) {
      if (!survives[g]) continue;
      const auto extent = metadata.groups[g].footer->ExtentOf(column, metadata.groups[g].index);
      all.bytes += extent.text;
      all.certain &= extent.text_certain && !metadata.groups[g].MadeUp(column);
    }
    return all;
  }
  // The row group of a sample that stands for the `step` ones from this one on. Not always the first of them: those of each file can
  // come in the same order, for example by time. It can be behind the last one.
  static size_t Sampled(size_t from, size_t step) {
    return from + static_cast<size_t>((BloomHashAvalanche(from / step) >> 32) * step >> 32);
  }
  // Which row groups can have a row for the predicates, and have any at all. It looks at one of each `step`.
  std::vector<bool> Survivors(std::span<const std::shared_ptr<const BoundExpr>> predicates, size_t step = 1) const {
    std::vector<size_t> identity(metadata.schema.fields.size());
    std::iota(identity.begin(), identity.end(), size_t{0});
    ScanProjection proj;
    proj.filtering = true;
    proj.filters = identity;
    proj.predicates = predicates;
    std::vector<bool> survives(metadata.groups.size());
    const FooterColumns* footer = nullptr;
    constexpr size_t kManyGroups = 8;
    std::vector<std::shared_ptr<const BoundExpr>> some;
    auto tested = predicates;  // In the row groups of this file.
    if (predicates.empty() || !ContradictoryRanges(proj))
      for (size_t from = 0; from < metadata.groups.size(); from += step) {
        const auto g = Sampled(from, step);
        if (g >= metadata.groups.size()) continue;
        const auto& group = metadata.groups[g];
        if (group.footer != footer && !predicates.empty()) {
          footer = group.footer;
          tested = predicates;
          if (footer->groups() >= kManyGroups) tested = some = ThatMayExclude(Layout(group), identity, predicates);
        }
        survives[g] = (tested.empty() || MayMatch(Layout(group), group, identity, tested)) && VisibleRows(group) > 0;
      }
    return survives;
  }
  bool HasFewValues(size_t c) const override {
    // A few row groups stand for all. A value takes about eight bytes in a dictionary: a text has four for its length alone. A
    // writer goes on without a dictionary that has become too large, but not without one so small.
    constexpr double kValueBytes = 8, kRowsPerValue = 256;
    const auto& groups = metadata.groups;
    if (metadata.schema.fields[c].type.is_nested()) return false;
    for (size_t g = 0; g < groups.size(); g += std::max<size_t>(1, groups.size() / 4)) {
      if (groups[g].MadeUp(c) || !groups[g].rows) continue;
      const auto chunk = groups[g].Column(c);
      if (chunk.dictionary_bytes <= 0 || chunk.length <= 0) return false;
      const double unpacked = std::max(1.0, static_cast<double>(chunk.uncompressed_bytes) / static_cast<double>(chunk.length));
      if (static_cast<double>(chunk.dictionary_bytes) * unpacked / kValueBytes > static_cast<double>(groups[g].rows) / kRowsPerValue) return false;
    }
    return true;
  }
  std::optional<double> MostValues(size_t c) const override {
    // A few row groups stand for all. A value takes two bytes of a dictionary or more, however well it is compressed.
    constexpr size_t kSample = 8;
    constexpr double kValueBytes = 2, kRowsInGroup = 16, kRows = 4;  // The last two are for each value.
    const auto& groups = metadata.groups;
    if (metadata.schema.fields[c].type.is_nested()) return {};
    double most = 0, sum = 0, sampled = 0, all_rows = 0;
    // Whether the groups seem to have the same values: each value has many rows in a group, and the values of no group all come after
    // those of another one.
    bool alike = true;
    std::optional<std::pair<int64_t, int64_t>> numbers;  // The largest least value, and the least largest one.
    std::optional<std::pair<std::string_view, std::string_view>> texts;
    for (const auto& group : groups) all_rows += static_cast<double>(group.rows);
    for (size_t g = 0; g < groups.size(); g += std::max<size_t>(1, groups.size() / kSample)) {
      const auto& group = groups[g];
      const auto rows = static_cast<double>(group.rows);
      if (!group.rows) continue;
      sampled += rows;
      if (const auto* made_up = group.MadeUp(c)) {
        if (!made_up->constant()) return all_rows;
        sum += 1;
        most = std::max(most, 1.0);
        alike = false;
        continue;
      }
      const auto chunk = group.Column(c);
      if (chunk.null_count == group.rows) continue;
      const bool text = metadata.schema.fields[c].type.has_byte_offsets();
      auto values = static_cast<double>(chunk.dictionary_bytes) / kValueBytes;
      if (!chunk.full_dictionary) {
        // Some pages may not use the dictionary, and nobody says so. Each value that is only there takes four bytes in them, or for a text
        // four for its length and one more. They can have no more values than that leaves room for.
        if (!chunk.plain_or_dictionary || chunk.uncompressed_bytes < 0) return all_rows;
        values += static_cast<double>(std::max<int64_t>(chunk.uncompressed_bytes - chunk.dictionary_bytes, 0)) / (text ? 5 : 4);
      }
      most = std::max(most, values);
      sum += std::min(values, rows);
      alike = alike && values * kRowsInGroup <= rows;
      if (text) {
        if (!chunk.lower || !chunk.upper) alike = false;
        else texts = texts ? std::pair{std::max(texts->first, *chunk.lower), std::min(texts->second, *chunk.upper)} : std::pair{*chunk.lower, *chunk.upper};
      } else if (const auto bounds = IntegerBounds(chunk, Layout(group).encodings[c], metadata.schema.fields[c].type)) {
        numbers = numbers ? std::pair{std::max(numbers->first, bounds->first), std::min(numbers->second, bounds->second)} : *bounds;
      } else {
        alike = false;
      }
    }
    if (!sampled) return {};
    alike = alike && !(numbers && numbers->first > numbers->second) && !(texts && texts->first > texts->second);
    const double values = std::max(1.0, alike ? most : sum * all_rows / sampled);
    return values * kRows > all_rows ? all_rows : values;
  }
  std::optional<ScanCosts> CostsOf(std::span<const size_t> columns) const override {
    // A few row groups stand for all. A wide table has too many chunks to look at each.
    constexpr size_t kSample = 4;
    const auto& groups = metadata.groups;
    const auto step = std::max<size_t>(1, groups.size() / kSample);
    ScanCosts costs;
    double sampled = 0;
    for (size_t g = 0; g < groups.size(); ++g) {
      costs.rows += static_cast<double>(groups[g].rows);
      if (g % step == 0) sampled += static_cast<double>(groups[g].rows);
    }
    if (!sampled) return {};
    costs.parts = static_cast<double>(groups.size());
    for (const auto c : columns) {
      auto& column = costs.columns.emplace_back();
      column.pages = 0;
      for (size_t g = 0; g < groups.size(); g += step) {
        if (!groups[g].rows) continue;
        const auto extent = groups[g].footer->ExtentOf(c, groups[g].index);
        column.bytes += (extent.compressed + extent.plain) * costs.rows / sampled;
        column.plain += extent.plain * costs.rows / sampled;
        costs.row_bytes += extent.decoded / sampled;
        costs.most_row_bytes += extent.most_decoded / sampled;
        column.pages += extent.pages * costs.rows / sampled;
      }
    }
    return costs;
  }
  void ProjectByteLengths(BoundPlan& plan, ScanProjection& projection) const override {
    detail::ProjectByteLengths(plan, projection);
  }
  void ProjectCodedText(const BoundPlan& plan, ScanProjection& projection) const override {
    // A sort keeps the dictionaries. That has to pay, and how many texts a CASE leaves is not known. So only columns as they are.
    if (projection.sorts_all)
      for (size_t c = 0; c < std::min<size_t>({projection.gathers_text.size(), plan.values.size(), 64}); ++c)
        if (projection.gathers_text[c] && plan.values[c]->op == Op::Column) projection.accepts_coded_text |= uint64_t{1} << c;
    detail::ProjectCodedText(plan, projection, true);
  }
  bool CanUseCutoff(size_t) const override { return !positions && !coverage && !reuse; }
  bool IsPositionFetch() const override { return positions != nullptr; }
  // One context reads a whole row group, and those that read later ones wait for it.
  bool KeepsOrderWithin(uint64_t rows) const override {
    return metadata.groups.size() < 2 ||
        std::ranges::all_of(metadata.groups, [&](const auto& group) { return uint64_t(group.rows) <= rows; });
  }
  // Of the files, with hidden rows.
  uint64_t AllRows() const {
    uint64_t total = 0;
    for (const auto& group : metadata.groups) total += static_cast<uint64_t>(group.rows);
    return total;
  }
  uint64_t VisibleRows(const RowGroup& group) const { return VisibleRows(group, 0, group.rows); }
  uint64_t VisibleRows(const RowGroup& group, int64_t begin, int64_t end) const {
    const auto rows = static_cast<uint64_t>(end - begin);
    return hidden ? rows - hidden->Count(group.ordinal + begin, group.ordinal + end) : rows;
  }
  std::optional<uint64_t> EstimatedRows() const override { return AllRows() - (hidden ? hidden->total() : 0); }
  bool HidesRows() const override { return hidden != nullptr; }
  std::optional<ScanTotals> Totals(std::span<const std::pair<size_t, SummaryNeed>> columns) const override {
    if (positions || coverage || reuse || hidden || ReadsHostFiles()) return {};
    ScanTotals out{.rows = AllRows()};
    for (const auto& [c, need] : columns) out.columns.push_back(TotalsOf(c, need));
    if (!columns.empty() && std::ranges::none_of(out.columns, [](const auto& column) { return column.has_value(); })) return {};
    CheckFile();
    for (const auto& part : bound->parts) part->CheckVersion();
    return out;
  }
  std::optional<ColumnTotals> TotalsOf(size_t c, const SummaryNeed& need) const {
    const auto& type = metadata.schema.fields[c].type;
    if (type.is_nested()) return {};
    if (file) metadata.columns->Keep(c);
    else for (const auto& part : bound->parts) part->layout.columns->Keep(c);
    ColumnTotals out;
    std::optional<std::pair<Int128, Int128>> numbers;
    std::optional<std::pair<std::string_view, std::string_view>> texts;
    for (const auto& group : metadata.groups) {
      if (group.rows <= 0) continue;
      const auto stats = group.Column(c);
      if (stats.null_count < 0) return {};
      out.present += static_cast<uint64_t>(group.rows - stats.null_count);
      if (!need.extremes) continue;
      if (stats.null_count == group.rows) {
        if (stats.lower || stats.upper) return {};
        continue;
      }
      const auto& layout = Layout(group);
      if (layout.schema.fields[c].type != type) return {};
      if (type.has_byte_offsets()) {
        const auto own = ExtremeStrings(stats, type);
        if (!own) return {};
        texts = texts ? std::pair{std::min(texts->first, own->first), std::max(texts->second, own->second)} : *own;
      } else {
        const auto own = ExtremeNumbers(stats, layout.encodings[c], type);
        if (!own) return {};
        numbers = numbers ? std::pair{std::min(numbers->first, own->first), std::max(numbers->second, own->second)} : *own;
      }
    }
    const auto text = [&](std::string_view value) {
      BoundExpr out{Op::Literal, type, false};
      out.text = value;
      return std::make_shared<const BoundExpr>(std::move(out));
    };
    const auto number = [&](Int128 value) {
      BoundExpr out{Op::Literal, type, false};
      if (type.id() == TypeId::Decimal128) out.decimal = value;
      else out.value = static_cast<int64_t>(value);
      return std::make_shared<const BoundExpr>(std::move(out));
    };
    if (texts) out.least = text(texts->first), out.greatest = text(texts->second);
    if (numbers) out.least = number(numbers->first), out.greatest = number(numbers->second);
    return out;
  }
  bool HasNoNulls(size_t column) const override {
    return !metadata.schema.fields[column].type.is_nested() &&
           std::ranges::all_of(metadata.groups, [&](const auto& group) { return group.rows <= 0 || group.Column(column).null_count == 0; });
  }
  NoValues HasNoValues(size_t column) const override {
    if (metadata.schema.fields[column].type.is_nested()) return NoValues::Unknown;
    const auto untyped = [&](const FileLayout& file) { return file.encodings[column].only_nulls; };
    if (file ? untyped(metadata) : std::ranges::all_of(bound->parts, [&](const auto& part) { return untyped(part->layout); })) return NoValues::OfType;
    const auto only_nulls = [&](const auto& group) { return group.rows <= 0 || untyped(Layout(group)) || group.Column(column).null_count == group.rows; };
    return std::ranges::all_of(metadata.groups, only_nulls) ? NoValues::InRows : NoValues::Unknown;
  }
  std::optional<ScanFilterEstimate> EstimateScan(
      std::span<const std::shared_ptr<const BoundExpr>> predicates,
      const std::vector<bool>& wanted, size_t most_groups) const override {
    ScanFilterEstimate out;
    const size_t ncols = metadata.schema.fields.size();
    out.total_groups = metadata.groups.size();
    const auto step = std::max<size_t>(1, out.total_groups / most_groups + (out.total_groups % most_groups != 0));
    out.columns.resize(ncols);

    // Several estimates go through the same columns. A sample is not worth to decode them for all row groups.
    const auto keep = [&](size_t c) {
      if (step > 1) return;
      if (file) metadata.columns->Keep(c);
      else for (const auto& part : bound->parts) part->layout.columns->Keep(c);
    };
    for (const auto& predicate : predicates) VisitColumnRefs(*predicate, keep);
    out.total_rows = *EstimatedRows();
    std::vector<bool> survives(metadata.groups.size());
    double scale = 1;  // from the sample to all rows
    if (positions) {
      out.surviving_rows = positions->size();
      out.surviving_groups = out.surviving_rows ? out.total_groups : 0;
    } else {
      survives = Survivors(predicates, step);
      uint64_t seen = 0;
      for (size_t from = 0; from < survives.size(); from += step) {
        const auto g = Sampled(from, step);
        if (g >= survives.size()) continue;
        seen += VisibleRows(metadata.groups[g]);
        if (!survives[g]) continue;
        ++out.surviving_groups;
        out.surviving_rows += VisibleRows(metadata.groups[g]);
      }
      if (step > 1 && seen) {
        scale = static_cast<double>(out.total_rows) / static_cast<double>(seen);
        out.surviving_rows = static_cast<uint64_t>(std::llround(static_cast<double>(out.surviving_rows) * scale));
        out.surviving_groups = std::min(out.total_groups, out.surviving_groups * step);
      }
    }

    // Column bounds over the whole table (for its number of distinct values) and over the
    // surviving row groups. The row groups of one column lie side by side, so the loop takes
    // one column after the other. The footers keep the bounds as numbers for the next query.
    const auto widen = [](bool& known, int64_t& low, int64_t& high, const std::pair<int64_t, int64_t>& by) {
      low = known ? std::min(low, by.first) : by.first;
      high = known ? std::max(high, by.second) : by.second;
      known = true;
    };
    const FileLayout& first = file ? static_cast<const FileLayout&>(metadata) : bound->parts.front()->layout;
    const bool any = std::ranges::find(survives, true) != survives.end();
    const bool all = step == 1 && !positions && out.surviving_groups == out.total_groups;
    // If all row groups are left, each footer says it at once.
    const auto of_all = [&](size_t c, const Type& type, ScanColumnStats& to) {
      bool known = true;
      const auto add = [&](const FooterColumns& columns) {
        const auto* kept = known ? columns.IntegersOf(c, type, false) : nullptr;
        known = kept && kept->together != FooterColumns::Integers::Unknown;
        if (known && kept->together == FooterColumns::Integers::Known)
          widen(to.has_total_bounds, to.total_min_int, to.total_max_int, {kept->least, kept->greatest});
      };
      if (file) add(*metadata.columns);
      else for (const auto& part : bound->parts) add(*part->layout.columns);
      if (!known) return false;
      std::tie(to.has_int_bounds, to.min_int, to.max_int) = std::tie(to.has_total_bounds, to.total_min_int, to.total_max_int);
      return true;
    };
    for (size_t c = 0; c < ncols; ++c) {
      const auto& type = metadata.schema.fields[c].type;
      if (!wanted[c] || !HasIntegerBounds(type)) continue;
      if (HasIntegerBounds(type, first.encodings[c])) keep(c);  // Others ask for its ranges too.
      if (ScanColumnStats together; all && of_all(c, type, together)) {
        out.columns[c] = together;
        continue;
      }
      const FooterColumns* footer = nullptr;
      const FooterColumns::Integers* kept = nullptr;
      auto dst = out.columns[c];
      bool total = true, surviving = any;  // Until the bounds of a row group are not known.
      for (size_t from = 0; from < metadata.groups.size() && (total || surviving); from += step) {
        const auto g = Sampled(from, step);
        if (g >= metadata.groups.size()) continue;
        const auto& group = metadata.groups[g];
        if (group.rows <= 0 || (!total && !survives[g])) continue;
        if (group.footer != footer) footer = group.footer, kept = footer->IntegersOf(c, type, step > 1);
        std::optional<std::pair<int64_t, int64_t>> bounds;
        if (kept) {
          const auto state = kept->states[group.index];
          if (state == FooterColumns::Integers::NoValue) continue;
          if (state == FooterColumns::Integers::Known) bounds.emplace(kept->low[group.index], kept->high[group.index]);
        } else if (const auto& layout = Layout(group); HasIntegerBounds(layout.schema.fields[c].type, layout.encodings[c])) {
          const auto& column = group.Column(c);
          if (column.null_count == group.rows) continue;
          bounds = IntegerBounds(column, layout.encodings[c], type);
        }
        if (!bounds) {
          total = false;
          if (survives[g]) surviving = false;
          continue;
        }
        if (total) widen(dst.has_total_bounds, dst.total_min_int, dst.total_max_int, *bounds);
        if (survives[g] && surviving) widen(dst.has_int_bounds, dst.min_int, dst.max_int, *bounds);
      }
      dst.has_total_bounds &= total;
      dst.has_int_bounds &= surviving;
      out.columns[c] = dst;
    }
    // Only predicates ask for null counts, and decoding a column for nothing costs time.
    if (any)
      for (const auto& predicate : predicates)
        VisitColumnRefs(*predicate, [&](size_t c) {
          int64_t nulls = 0;
          // If all are left, the footer of a single file has the sum.
          const auto* together = file && !hidden && all ? metadata.columns->TogetherOf(c) : nullptr;
          if (together) nulls = together->nulls;
          for (size_t g = 0; !together && g < metadata.groups.size(); ++g) {
            if (!survives[g]) continue;
            const auto& group = metadata.groups[g];
            auto count = group.Column(c).null_count;
            // As if hidden rows were null as often as the others.
            if (hidden && count > 0) count = static_cast<int64_t>(double(count) * VisibleRows(group) / group.rows);
            nulls = count < 0 || nulls < 0 ? -1 : nulls + count;
          }
          out.columns[c].null_count = nulls > 0 && step > 1 ? static_cast<int64_t>(static_cast<double>(nulls) * scale) : nulls;
        });
    return out;
  }
  std::shared_ptr<ScanPlan> WithFields(std::span<const FieldPath> fields) const override {
    if (positions || coverage || reuse) return {};
    return std::make_shared<Plan>(*this, std::make_shared<const BoundMetadata>(*bound, fields));
  }
  std::shared_ptr<ScanPlan> WithParts(std::span<const Parts> of_columns) const override {
    if (positions || coverage || reuse) return {};
    return std::make_shared<Plan>(*this, std::make_shared<const BoundMetadata>(*bound, of_columns));
  }
  std::shared_ptr<ScanPlan> FetchPositions(
      std::shared_ptr<const std::pmr::vector<uint64_t>> requested) const override {
    if (!requested) throw EngineError(ErrorCode::Invalid, "position fetch requires positions");
    const uint64_t total = AllRows();  // A position counts hidden rows.
    for (size_t i = 0; i < requested->size(); ++i) {
      if (i && (*requested)[i] <= (*requested)[i - 1])
        throw EngineError(ErrorCode::Invalid, "position fetch requires strictly increasing positions");
      if ((*requested)[i] >= total)
        throw EngineError(ErrorCode::Invalid, "position fetch index exceeds scan row count");
    }
    auto copy = std::make_shared<Plan>(*this);
    copy->reuse.reset();
    copy->coverage.reset();
    copy->cached_columns.clear();
    copy->save_pages = false;
    copy->positions = std::move(requested);
    return copy;
  }
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget> budget,
      const ScanProjection& projection, std::size_t contexts, std::span<const ScanKeyFilter> keys) const override {
    return std::make_unique<State>(*this, std::move(budget), projection, contexts, keys);
  }
  // This file is still open. So its footer can be read there, also if nobody may open the path any more.
  void CheckFile() const {
    if (const auto* local = dynamic_cast<const LocalFile*>(file.get()))
      if (!Untouched(LocalFile::VersionAt(path), local->version(), path) && !metadata.columns->IsFooterOf(*local)) FileChanged(path);
  }
  std::shared_ptr<File> file;
  std::string path;  // Of `file`, for a look at it when the scan runs, perhaps from another folder.
  uint32_t range_rows = kRangeRows;
  std::shared_ptr<const BoundMetadata> bound;
  bool reads_host_files = Note(std::ranges::any_of(bound->parts, [](const auto& part) { return IsHostFile(part->file.get()); }) ||
                               IsHostFile(file.get()));
  static bool Note(bool reads) {
    if (reads) host_files_seen.store(true, std::memory_order_relaxed);
    return reads;
  }
  // Its row counts and statistics include hidden rows. They can rule rows out, but they can answer a
  // question only for a row group without hidden rows, where VisibleRows(group) == group.rows.
  const FileMetadata& metadata;
  std::shared_ptr<PageReuse> reuse;
  std::shared_ptr<CoveringRange> coverage;
  std::shared_ptr<const std::pmr::vector<uint64_t>> positions;
  std::shared_ptr<const HiddenRows> hidden;  // Null if there are none. A fetch of positions only counts them.
  std::vector<bool> cached_columns;
  bool save_pages = false;
};

State::State(const Plan& plan, std::shared_ptr<QueryBudget> budget,
    const ScanProjection& projection, std::size_t contexts, std::span<const ScanKeyFilter> keys)
    : plan_(plan),
      predicates_(projection.predicates), budget_(std::move(budget)), resource_(budget_),
      selected_(&resource_), output_columns_(&resource_), string_filters_(&resource_), column_terms_(&resource_), contexts_(&resource_), threads_(contexts),
      preserve_storage_(projection.preserve_storage), end_row_(projection.end_row), wanted_rows_(std::max<uint64_t>(projection.wanted_rows, 1)) {
  // The grouped build finishes before the probe opens. Reuse compact rows only
  // when both scans apply exactly the same key test to the same file version.
  if (plan.reuse) {
    const auto* file = dynamic_cast<const LocalFile*>(plan.file.get());
    const bool candidate = keys.size() == 1 && projection.filters.size() == 1 &&
        predicates_.empty() && file && file->Unchanged() &&
        (keys.front().filter->sparse_exact() ||
         (!keys.front().filter->dense() && !keys.front().filter->words().empty()));
    auto& reuse = *plan.reuse;
    if (!reuse.complete_probe) {
      std::call_once(reuse.opened, [&] { reuse.pages.emplace(budget_); });
    } else if (plan.save_pages) {
      if (candidate && std::ranges::find(projection.outputs, projection.filters.front()) != projection.outputs.end() &&
          std::ranges::all_of(projection.outputs, [&](size_t c) {
            return plan.cached_columns[c] && !plan.schema().fields[c].type.has_byte_offsets();
          })) {
        try {
          reuse.rows.emplace(budget_, plan.metadata.groups.size(), *keys.front().filter,
                             plan.schema().fields[projection.filters.front()], plan.schema(), projection.outputs);
          saving_ = &*reuse.rows;
        } catch (const EngineError& e) {
          if (e.code() != ErrorCode::ResourceLimit) throw;
        }
      } else reuse.pages.emplace(budget_);
    } else if (candidate && reuse.rows && reuse.complete_probe->Unchanged() &&
               reuse.rows->Matches(*keys.front().filter, plan.schema().fields[projection.filters.front()])) {
      replay_ = &*reuse.rows;
    }
    if (reuse.pages) pages_ = &*reuse.pages;
  }
  if (!plan.positions && !replay_) hidden_ = plan.hidden.get();
  if (plan.positions && (!predicates_.empty() || !keys.empty()))
    throw EngineError(ErrorCode::Internal, "position fetch does not accept predicates or runtime filters");
  if (plan.positions) {
    eager_columns_ = 0;
  } else {
    const auto& eager = projection.filtering ? projection.filters : projection.outputs;
    selected_.assign(eager.begin(), eager.end());
    eager_columns_ = eager.size();
    if (replay_) {
      for (auto c : projection.outputs) {
        const auto field = replay_->Index(plan.schema().fields[c]);
        saved_columns_.push_back(field);
        if (field != SelectedRows::absent && std::ranges::find(selected_, c) == selected_.end())
          selected_.push_back(c);
      }
      // The key must be among the captured output columns to bypass its reader.
      eager_columns_ = selected_.size();
    }
  }
  for (size_t i = 0; i < eager_columns_; ++i) key_lanes_.push_back(KeyLanes::Of(plan.schema().fields[selected_[i]].type).value_or(KeyLanes{0, false}));
  (projection.cutoff && projection.cutoff->is_text() ? text_cutoff_ : cutoff_) = projection.cutoff;
  passes_places_ = projection.require_positions;
  batch_waits_ = projection.batch_waits;
  made_row_bytes_ = projection.made_row_bytes;
  consumer_rows_ = projection.consumer_rows;
  consumer_bytes_ = projection.consumer_bytes;
  if (text_cutoff_) OrderByText();
  if (cutoff_) {
    key_filter_ = eager_columns_ && selected_.front() == cutoff_->column;
    if (!key_filter_) selected_.push_back(cutoff_->column);
    // Start with the groups that can hold the best keys, so the bound
    // tightens early and excludes most of the others by their statistics.
    std::pmr::vector<std::pair<uint64_t, uint32_t>> ranked(&resource_);
    const auto& groups = plan.metadata.groups;
    ranked.reserve(groups.size());
    for (size_t g = 0; g < groups.size(); ++g)
      ranked.emplace_back(BestRank(groups[g]).value_or(UINT64_MAX), static_cast<uint32_t>(g));
    std::ranges::sort(ranked);
    order_.reserve(groups.size());
    for (const auto& [rank, g] : ranked) order_.push_back(g);
  }
  for (auto c : projection.outputs) {
    const auto found = std::find(selected_.begin(), selected_.end(), c);
    output_columns_.push_back(found - selected_.begin());
    if (found == selected_.end()) selected_.push_back(c);
  }
  if (!projection.byte_lengths.empty()) {
    lengths_.resize(selected_.size());
    for (size_t i = 0; i < projection.outputs.size(); ++i)
      if (std::ranges::find(projection.byte_lengths, projection.outputs[i]) != projection.byte_lengths.end())
        lengths_[output_columns_[i]] = true;
  }
  if (!projection.counted.empty() && !plan.positions && !plan.coverage && !plan.reuse) {
    counted_.resize(selected_.size());
    // A column that a filter reads as well is read anyway.
    for (size_t slot = projection.filtering ? projection.filters.size() : 0; slot < selected_.size(); ++slot) {
      const auto& type = plan.schema().fields[selected_[slot]].type;
      if (!type.is_nested() && std::ranges::find(projection.counted, selected_[slot]) != projection.counted.end())
        counted_[slot] = std::make_unique<const ConstantColumn>(ConstantColumn::Zero(type));
    }
  }
  if (!projection.coded_text.empty()) {
    coded_.resize(selected_.size());
    for (size_t i = 0; i < projection.outputs.size(); ++i)
      if (std::ranges::find(projection.coded_text, projection.outputs[i]) != projection.coded_text.end())
        coded_[output_columns_[i]] = true;
    texts_stay_ = projection.sorts_all;
  }
  nested_selected_ = std::ranges::any_of(selected_, [&](auto c) { return plan.schema().fields[c].type.is_nested(); });
  // Keep dictionary IDs or PLAIN page offsets through selection only when
  // the remaining predicates do not need a UTF-8 view of the column.
  for (const auto& expr : predicates_) {
    auto filter = StringPredicate::Bind(*expr);
    if (!filter) break;
    string_filters_.push_back(*filter);
  }
  BindEntryFilters();
  // The next predicate can share the scan's exact integer bitmap kernel.
  // Consume it only on pages where all preceding predicates were applied.
  const auto prefix = string_filters_.size();
  if (prefix < predicates_.size()) {
    const auto& expr = *predicates_[prefix];
    if (expr.op == Op::IsIn && expr.left->op == Op::Column &&
        (expr.left->type == Type::Int32 || expr.left->type == Type::Int64)) {
      const auto& values = expr.membership->integers;
      if (!values.empty() && values.back() <= INT64_MAX && values.back() - values.front() < 64) {
        membership_column_ = expr.left->column;
        integer_membership_.emplace(values.front(), values.back(), values.size(), sizeof(uint64_t), &resource_);
        for (const auto value : values) integer_membership_->Insert(value);
      }
    }
  }
  if (!string_filters_.empty()) {
    std::ranges::sort(string_filters_, {}, &StringPredicate::column);
    column_terms_.resize(eager_columns_);
    for (size_t first = 0; first < string_filters_.size();) {
      const auto c = string_filters_[first].column;
      size_t end = first + 1;
      while (end < string_filters_.size() && string_filters_[end].column == c) ++end;
      column_terms_[c] = std::span(string_filters_).subspan(first, end - first);
      first = end;
    }
    for (const auto& expr : predicates_.subspan(string_filters_.size()))
      VisitColumnRefs(*expr, [&](size_t c) { if (!HasEntryFilter(c)) column_terms_[c] = {}; });
    // A positive literal often selects only a few rows. Read a separate
    // NOT LIKE column afterwards, retaining its filter slot for output
    // and page statistics. No residual expression may need its values.
    late_search_ = projection.filtering && keys.empty() && !nested_selected_ && string_filters_.size() == predicates_.size() &&
        column_terms_.back().size() == 1 && string_filters_.back().search && string_filters_.back().negate &&
        std::ranges::any_of(string_filters_, [](const auto& p) { return p.search && !p.negate; });
  }
  if (!plan.positions && !replay_ && !nested_selected_) BindDictionaryTests();
  if (!plan.positions && !replay_ && !predicates_.empty()) BindBloomClauses();
  if (!plan.positions && !plan.coverage && !plan.reuse && !cutoff_ && !nested_selected_) BindSettledColumns(keys);
  // A comparison between required columns has no literal bound or null
  // page to test. Preserve the normal coalesced reads for that scan.
  auto uses_bounds = [&](auto&& self, const BoundExpr& expr) -> bool {
    CheckStack();
    if (expr.op == Op::And || expr.op == Op::Or)
      return self(self, *expr.left) || self(self, *expr.right);
    if (expr.left && expr.right && expr.left->op == Op::Column && expr.right->op == Op::Column)
      return plan.schema().fields[selected_[expr.left->column]].nullable ||
             plan.schema().fields[selected_[expr.right->column]].nullable;
    return true;
  };
  search_page_bounds_ = std::ranges::any_of(predicates_, [&](const auto& e) { return uses_bounds(uses_bounds, *e); });
  if (!plan.positions && !plan.coverage && !replay_ && !nested_selected_)
    for (const auto& hint : projection.hints) {
      size_t slot = selected_.size();
      VisitColumnRefs(*hint, [&](size_t c) { slot = std::ranges::find(selected_, c) - selected_.begin(); });
      if (slot == selected_.size()) continue;
      hints_.push_back(RemapColumns(hint, [slot](size_t) { return slot; }));
      hint_slots_.push_back(slot);
    }
  if (!plan.positions && !plan.coverage && !plan.reuse && projection.summaries && keys.empty() && BindNegations()) {
    for (size_t i = 0; i < projection.outputs.size(); ++i)
      summaries_.push_back({projection.outputs[i], (*projection.summaries)[i]});
    // The number of rows alone asks nothing of any column, so the first filter column can stand for that. A filter such
    // as `NOT false` has none, and then the rows are counted as usual.
    if (summaries_.empty() && !selected_.empty()) summaries_.push_back({selected_.front(), {}});
    summarizes_ = !summaries_.empty() || predicates_.empty();
  }
  const bool no_rows = (plan.positions && plan.positions->empty()) || ContradictoryRanges(projection);
  // The footers settle some queries without a look at the data: which row groups can
  // match, how many rows there are. So every file has to be the one that was planned.
  // Of several, the contexts check those that they do not open when they get to them.
  // Fetching positions continues a scan that has done this.
  if (!plan.positions && !no_rows) {
    plan.CheckFile();
    checked_.resize(plan.bound->parts.size());
  }
  if (no_rows)
    next_ticket_ = plan.metadata.groups.size();
  else if (contexts > 1 && !selected_.empty() && !nested_selected_ &&
           !plan.coverage && !plan.reuse && budget_->state()->limit / contexts >= (8U << 20))
    PlanRanges(contexts, keys, projection);
  if (auto* op = ProfileScope::Current()) {
    ProfileSlot::Add(op->op.row_groups_total, plan.metadata.groups.size());
    ProfileSlot::Add(op->op.row_groups_pruned, next_ticket_.load());
  }
  if (plan.ReadsHostFiles()) {
    host_reads_ = std::make_unique<std::atomic<bool>[]>(contexts);
    // All of them have the same.
    const auto note = [&](const File* file) { if (const auto* of_host = dynamic_cast<const HostFile*>(file)) times_ = &of_host->times(); };
    note(plan.file.get());
    for (const auto& part : plan.bound->parts) if (!times_) note(part->file.get());
  }
  contexts = std::clamp<size_t>(plan.metadata.groups.size() + boundaries_.size(), 1, contexts);
  contexts_.reserve(contexts);
  const auto* vectored = dynamic_cast<const VectoredFile*>(plan.file.get());
  for (std::size_t i = 0; i < contexts; ++i) {
    auto& context = contexts_.emplace_back(budget_, &resource_);
    if (host_reads_) context.windows = std::make_unique<Windows>(budget_->state());
    context.SetFile(plan.file.get(), cancel_.token());
    context.vectored = vectored;
    context.layout = &plan.metadata;
  }
}

// A filter that costs little per value: the column against literals.
bool ComparesLiterals(const BoundExpr& expr) {
  CheckStack();
  auto literal = [](const BoundExpr* e) {
    while (e->op == Op::Cast) e = e->left.get();
    return e->op == Op::Literal;
  };
  auto column = [](const BoundExpr* e) {
    if (e->op == Op::Cast && e->type.integer_bits() && e->left->type.integer_bits()) e = e->left.get();
    return e->op == Op::Column;
  };
  const auto* left = expr.left.get();
  const auto* right = expr.right.get();
  switch (expr.op) {
    case Op::And: case Op::Or: return ComparesLiterals(*left) && ComparesLiterals(*right);
    case Op::Not: return ComparesLiterals(*left);
    case Op::IsNull: case Op::IsNotNull: return column(left);
    // Longer lists are looked up in a hash table.
    case Op::IsIn: return column(left) && !expr.membership->integers.empty() && expr.membership->integers.size() <= 8;
    case Op::Between: return column(left) && literal(right) && literal(expr.otherwise.get());
    case Op::Equal: case Op::NotEqual: case Op::Less: case Op::LessEqual:
      return (column(left) && literal(right)) || (literal(left) && column(right));
    default: return false;
  }
}

namespace {
const BoundExpr* BloomColumn(const BoundExpr* e) {
  while (e && e->op == Op::Cast) {
    const auto from = e->left->type, to = e->type;
    if (!from.integer_bits() || !to.integer_bits()) break;
    const bool lossless = (from.is_unsigned_integer() == to.is_unsigned_integer() && to.integer_bits() >= from.integer_bits()) ||
                          (!to.is_unsigned_integer() && to.integer_bits() > from.integer_bits());
    if (!lossless) break;
    e = e->left.get();
  }
  return e && e->op == Op::Column ? e : nullptr;
}

std::pair<Int128, Int128> BloomIntDomain(BloomType bt, bool& is_64) noexcept {
  is_64 = bt == BloomType::Int64 || bt == BloomType::UInt64;
  switch (bt) {
    case BloomType::Int8: return {INT8_MIN, INT8_MAX};
    case BloomType::Int16: return {INT16_MIN, INT16_MAX};
    case BloomType::Int32: return {INT32_MIN, INT32_MAX};
    case BloomType::Int64: return {INT64_MIN, INT64_MAX};
    case BloomType::UInt8: return {0, UINT8_MAX};
    case BloomType::UInt16: return {0, UINT16_MAX};
    case BloomType::UInt32: return {0, UINT32_MAX};
    case BloomType::UInt64: return {0, UINT64_MAX};
    default: return {1, 0};
  }
}

const BoundExpr* BloomLiteral(const BoundExpr* e) {
  if (!e) return nullptr;
  if (e->op == Op::Literal) return e;
  if (e->op == Op::Cast && e->type.integer_bits() && e->left->op == Op::Literal && e->left->type.integer_bits()) {
    const auto v = LiteralNumber(*e->left);
    const bool uns = e->type.is_unsigned_integer();
    const auto bits = e->type.integer_bits();
    const Int128 lo = uns ? Int128{0} : -(Int128{1} << (bits - 1));
    const Int128 hi = uns ? ((Int128{1} << bits) - 1) : ((Int128{1} << (bits - 1)) - 1);
    if (v >= lo && v <= hi) return e->left.get();
  }
  return nullptr;
}
}  // namespace

void State::BindBloomClauses() {
  const bool any_bloom = plan_.file ? plan_.metadata.columns->has_bloom()
      : std::ranges::any_of(plan_.bound->parts, [](const auto& part) { return part->layout.columns->has_bloom(); });
  if (!any_bloom) return;
  constexpr size_t kMaxClauses = 32;
  struct RawClause {
    size_t slot = 0;
    bool is_bytes = false;
    std::vector<Int128> integers;
    std::vector<uint64_t> byte_hashes;
  };
  auto extract = [&](auto&& self, const BoundExpr& expr, std::optional<size_t>& slot, RawClause& out) -> bool {
    CheckStack();
    if (expr.op == Op::Or)
      return self(self, *expr.left, slot, out) && self(self, *expr.right, slot, out) &&
             out.integers.size() + out.byte_hashes.size() <= kMaxBloomCandidates;
    auto accept_col = [&](const BoundExpr* node, Type& col_type) -> bool {
      const auto* col = BloomColumn(node);
      if (!col || col->column >= eager_columns_) return false;
      if (slot && *slot != col->column) return false;
      col_type = plan_.schema().fields[selected_[col->column]].type;
      if (!col_type.integer_bits() && !col_type.has_byte_offsets()) return false;
      slot = col->column;
      out.slot = col->column;
      out.is_bytes = col_type.has_byte_offsets();
      return true;
    };
    if (expr.op == Op::Equal) {
      Type col_type = Type::Int64;
      const BoundExpr* lit = nullptr;
      if (accept_col(expr.left.get(), col_type)) lit = BloomLiteral(expr.right.get());
      else if (accept_col(expr.right.get(), col_type)) lit = BloomLiteral(expr.left.get());
      if (!lit) return false;
      if (out.is_bytes) {
        if (!lit->type.has_byte_offsets() || lit->type.is_text() != col_type.is_text()) return false;
        out.byte_hashes.push_back(BloomHashBytes(lit->text));
        return out.byte_hashes.size() <= kMaxBloomCandidates;
      }
      if (!lit->type.integer_bits()) return false;
      out.integers.push_back(LiteralNumber(*lit));
      return out.integers.size() <= kMaxBloomCandidates;
    }
    if (expr.op == Op::IsIn && expr.membership) {
      Type col_type = Type::Int64;
      if (!accept_col(expr.left.get(), col_type)) return false;
      const auto& list = *expr.membership;
      if (out.is_bytes) {
        if (list.strings.empty() || list.strings.size() > kMaxBloomCandidates) return false;
        for (const auto& s : list.strings) out.byte_hashes.push_back(BloomHashBytes(s));
        return out.byte_hashes.size() <= kMaxBloomCandidates;
      }
      if (list.integers.empty() || list.integers.size() > kMaxBloomCandidates) return false;
      out.integers.insert(out.integers.end(), list.integers.begin(), list.integers.end());
      return out.integers.size() <= kMaxBloomCandidates;
    }
    return false;
  };
  auto emit = [&](auto&& self, const BoundExpr& expr) -> void {
    CheckStack();
    if (bloom_clauses_.size() >= kMaxClauses) return;
    if (expr.op == Op::And) {
      self(self, *expr.left);
      self(self, *expr.right);
      return;
    }
    std::optional<size_t> slot;
    RawClause raw;
    if (!extract(extract, expr, slot, raw) || !slot) return;
    BloomClause clause{.slot = raw.slot, .is_bytes = raw.is_bytes};
    if (raw.is_bytes) {
      std::ranges::sort(raw.byte_hashes);
      raw.byte_hashes.erase(std::unique(raw.byte_hashes.begin(), raw.byte_hashes.end()), raw.byte_hashes.end());
      if (raw.byte_hashes.empty() || raw.byte_hashes.size() > kMaxBloomCandidates) return;
      clause.byte_hashes = std::move(raw.byte_hashes);
    } else {
      std::ranges::sort(raw.integers);
      raw.integers.erase(std::unique(raw.integers.begin(), raw.integers.end()), raw.integers.end());
      if (raw.integers.empty() || raw.integers.size() > kMaxBloomCandidates) return;
      clause.integers.reserve(raw.integers.size());
      for (const Int128 v : raw.integers) {
        clause.integers.push_back({v, BloomHashInt32(static_cast<uint32_t>(v)),
                                   BloomHashInt64(static_cast<uint64_t>(v))});
      }
    }
    bloom_clauses_.push_back(std::move(clause));
  };
  for (const auto& predicate : predicates_) {
    // Check the whole expression before descending so an earlier or sibling failing arm is never skipped.
    if (!IsNonThrowingScanExpr(*predicate, Overflow::AllMayHide)) break;
    emit(emit, *predicate);
  }
  if (!bloom_clauses_.empty())
    bloom_states_ = std::make_unique<std::atomic<uint8_t>[]>(plan_.metadata.groups.size());
}

bool State::HasInDomainCandidate(const BloomClause& clause, BloomType bt) noexcept {
  if (bt == BloomType::None) return false;
  if (bt == BloomType::Bytes) return clause.is_bytes && !clause.byte_hashes.empty();
  if (clause.is_bytes) return false;
  bool is_64 = false;
  const auto [lo, hi] = BloomIntDomain(bt, is_64);
  return std::ranges::any_of(clause.integers, [&](const BloomInt& c) { return c.value >= lo && c.value <= hi; });
}

bool State::ClauseMayMatchBloom(const BloomClause& clause, const FileLayout& layout, size_t c,
                                std::span<const uint8_t> bitset) noexcept {
  const auto& source = layout.columns->source(c);
  if (source.leaves.size() != 1) return true;
  const auto bt = source.leaves.front().bloom_type;
  const auto& encoding = layout.encodings[c];
  const auto& type = layout.schema.fields[c].type;
  if (bt == BloomType::Bytes) {
    if (!clause.is_bytes || encoding.only_nulls || encoding.uuid || encoding.fixed != 0 || !type.has_byte_offsets())
      return true;
    return std::ranges::any_of(clause.byte_hashes, [&](uint64_t h) { return ProbeSplitBlockBloom(bitset, h); });
  }
  if (bt == BloomType::None || clause.is_bytes || encoding.only_nulls || encoding.integers || encoding.days ||
      encoding.thousandths != 0 || encoding.big_endian || !type.integer_bits())
    return true;
  bool is_64 = false;
  const auto [lo, hi] = BloomIntDomain(bt, is_64);
  for (const auto& cand : clause.integers) {
    if (cand.value < lo || cand.value > hi) continue;
    if (ProbeSplitBlockBloom(bitset, is_64 ? cand.hash64 : cand.hash32)) return true;
  }
  return false;
}

void State::CountBloomPruned(size_t group) noexcept {
  uint8_t expected = kBloomPrunedUncounted;
  if (bloom_states_[group].compare_exchange_strong(expected, kBloomPrunedCounted, std::memory_order_relaxed)) {
    if (auto* op = ProfileScope::Current()) {
      ProfileSlot::Add(op->op.row_groups_pruned, 1);
      ProfileSlot::Add(op->op.bloom_filter_row_groups_pruned, 1);
    }
  }
}

void State::BindDictionaryTests() {
  if (predicates_.empty()) return;
  dictionary_tests_.resize(eager_columns_);
  KernelScratch scratch(&resource_);
  std::pmr::vector<uint32_t> selection(&resource_);
  for (size_t i = 0; i < predicates_.size(); ++i) {
    // Skipping a page must not hide an error of an earlier predicate.
    if (i && !IsNonThrowingScanExpr(*predicates_[i - 1], Overflow::AllMayHide)) break;
    const auto& predicate = predicates_[i];
    std::optional<size_t> column;
    bool one = true;
    VisitColumnRefs(*predicate, [&](size_t c) { one &= !column || *column == c; column = c; });
    if (!one || !column) continue;
    const auto& field = plan_.schema().fields[selected_[*column]];
    if (field.type.has_byte_offsets() || field.type == Type::Boolean) continue;
    BoundPlan test;
    test.predicates.push_back(RemapColumns(predicate, [](size_t) { return size_t{0}; }));
    if (field.nullable) {
      auto value = MutableBuffer::Allocate(budget_, sizeof(Int128)), validity = MutableBuffer::Allocate(budget_, 1);
      std::memset(value.data(), 0, value.size());
      validity.data()[0] = {};
      const Column null{std::move(value).Freeze(), std::move(validity).Freeze()};
      try {
        if (!SelectRows(scratch, test, {&null, 1}, 0, 1, selection, nullptr).empty()) continue;
      } catch (const EngineError& error) {
        // There may be no null row, so this failure is not the query's.
        if (error.code() == ErrorCode::Cancelled) throw;
        continue;
      }
    }
    auto& filter = dictionary_tests_[*column];
    filter.simple &= ComparesLiterals(*predicate);
    filter.plan.predicates.push_back(std::move(test.predicates.front()));
  }
}

void State::BindSettledColumns(std::span<const ScanKeyFilter> keys) {
  std::vector<size_t> filtered;
  for (const auto& predicate : predicates_) VisitColumnRefs(*predicate, [&](size_t slot) { filtered.push_back(slot); });
  std::ranges::sort(filtered);
  filtered.erase(std::unique(filtered.begin(), filtered.end()), filtered.end());
  for (const auto slot : filtered) {
    if (slot >= EarlyColumns()) break;
    const auto type = plan_.schema().fields[selected_[slot]].type;
    // The reader widens smaller integers in a step of its own. A bound of a floating-point column can be NaN.
    const bool plain = type.integer_bits() >= 32 || type == Type::Date32 || type == Type::Date64() ||
        type.has_unit() || type.id() == TypeId::Decimal128;
    if (!plain || std::ranges::find(output_columns_, slot) != output_columns_.end() ||
        std::ranges::any_of(keys, [&](const auto& key) { return key.column == slot; })) continue;
    std::vector<std::shared_ptr<const BoundExpr>> negations;
    const bool usable = std::ranges::all_of(predicates_, [&](const auto& predicate) {
      bool reads = false, others = false;
      VisitColumnRefs(*predicate, [&](size_t c) { (c == slot ? reads : others) = true; });
      if (!reads) return true;
      // Two row groups can prove a filter over two columns by one of them each. Their values need not fit together.
      if (others) return false;
      return (negations.emplace_back(Negation(predicate))) != nullptr;
    });
    if (!usable || negations.empty()) continue;
    auto& column = settled_.emplace_back();
    column.slot = slot;
    column.negations = std::move(negations);
  }
  if (settled_.empty()) return;
  for (const auto& group : plan_.metadata.groups)
    settled_rows_ = std::max(settled_rows_, static_cast<uint32_t>(std::clamp<int64_t>(group.rows, 0, 32768)));
}

const Buffer* State::SettledValues(const FileLayout& layout, const RowGroup& group, size_t slot, GroupStats& stats) {
  const auto found = std::ranges::find(settled_, slot, &SettledColumn::slot);
  if (found == settled_.end()) return nullptr;
  auto& column = *found;
  for (const auto& negation : column.negations)
    if (!NoneMatches(layout, group, selected_, *negation, &stats)) return nullptr;
  const auto encoding = layout.encodings[selected_[slot]];
  const uint8_t width = encoding.bytes <= 4 ? 4 : encoding.bytes <= 8 ? 8 : 16;
  // A value that passes the filters here passes them in every row group.
  std::call_once(column.made, [&] {
    try {
      auto values = MutableBuffer::Allocate(budget_, settled_rows_ * size_t{width});
      const auto value = ValueWithinBounds(stats.Column(selected_[slot]), encoding);
      const auto fill = [&]<class Word>(Word word) {
        auto* out = values.data();
        for (uint32_t i = 0; i < settled_rows_; ++i) std::memcpy(out + i * sizeof(Word), &word, sizeof(Word));
      };
      if (width == 4) fill(static_cast<int32_t>(value));
      else if (width == 8) fill(static_cast<int64_t>(value));
      else fill(value);
      column.values = std::move(values).Freeze();
      column.width = width;
    } catch (const EngineError& error) {
      // Then the column is read everywhere. Another attempt in each row group would only take time.
      if (error.code() != ErrorCode::ResourceLimit) throw;
    }
  });
  // Another file can store the column in another width.
  return column.width == width ? &column.values : nullptr;
}

bool MatchesKeys(const FileLayout& layout, const RowGroup& group, std::span<const size_t> selected,
                 std::span<const ScanKeyFilter> keys) {
  for (const auto& binding : keys) {
    const auto c = selected[binding.column];
    const auto& stats = group.Column(c);
    const auto bounds = IntegerBounds(stats, layout.encodings[c], layout.schema.fields[c].type);
    if (stats.null_count == group.rows ||
        (bounds && !binding.filter->MayMatchRange(bounds->first, bounds->second))) return false;
  }
  return true;
}

bool State::IsOutOfOrder(size_t column) const {
  const auto type = plan_.schema().fields[column].type;
  if (plan_.positions || type.is_unsigned_integer() || !(type.integer_bits() || type.is_date() || type.has_unit())) return false;
  std::optional<Int128> previous;
  for (const auto& group : plan_.metadata.groups) {
    const auto& layout = plan_.Layout(group);
    const auto& stats = group.Column(column);
    // A bound that is not a key can only reach too far.
    const auto bounds = ExtremeNumbers(stats, layout.encodings[column], type);
    // Of several sorted files a condition can leave one.
    if (!bounds || !MayMatch(layout, group, selected_, predicates_)) continue;
    if (previous && bounds->first < *previous) return true;
    previous = bounds->second;
  }
  return false;
}

// The positions to fetch that lie in these rows of a group.
std::span<const uint64_t> State::PositionsIn(const RowGroup& group, int64_t begin, int64_t end) const {
  const std::span<const uint64_t> all = *plan_.positions;
  const auto first = std::ranges::lower_bound(all, group.ordinal + begin);
  return {first, std::ranges::lower_bound(first, all.end(), group.ordinal + end)};
}

// How many parts a row group has if one with the `most` rows has so many, all of about the same size.
static uint64_t PartsOfSize(int64_t rows, int64_t most, uint64_t parts) {
  return std::max<uint64_t>(1, (static_cast<uint64_t>(rows) * parts + static_cast<uint64_t>(most) - 1) / static_cast<uint64_t>(most));
}

// Divides row groups so that contexts which take one part after the other end at about the same time. With whole row groups, ten of them take
// two rounds with eight contexts, and in the second one six contexts have nothing to do. A row group with the most rows goes into some number
// of parts, and the others into parts of that size. Each further part repeats the share `again` of the work of its row group.
class EvenParts {
 public:
  // `usual` is the number of parts otherwise, and `most` how many one with the most rows can have.
  EvenParts(std::span<const int64_t> rows, size_t contexts, uint64_t usual, uint64_t most, double again)
      : rows_(rows), most_(std::ranges::max(rows)), ends_(contexts), usual_(usual), best_(usual), usual_end_(End(usual)), best_end_(usual_end_) {
    // Nobody can end before all have the same number of rows. As each further part adds work, more of them help no more from some number on.
    const double even = static_cast<double>(std::accumulate(rows.begin(), rows.end(), int64_t{0})) / static_cast<double>(contexts);
    auto least = kPays * Time(usual, usual_end_, again);
    for (auto parts = usual + 1; parts <= std::min(most, 4 * usual + 12) && Time(parts, even, again) < least; ++parts) {
      const auto end = End(parts);
      // Each part costs processor time, so for next to nothing there are no more of them.
      if (const auto time = Time(parts, end, again); time < least) best_ = parts, best_end_ = end, least = 0.98 * time;
    }
  }
  uint64_t best() const { return best_; }
  // Whether the best number also saves so much if each part repeats this share.
  bool Pays(double again) const { return Time(best_, best_end_, again) < kPays * Time(usual_, usual_end_, again); }
  uint64_t Of(int64_t rows) const { return PartsOfSize(rows, most_, best_); }

 private:
  static constexpr double kPays = 0.9;  // At least a tenth of the time.
  static double Time(uint64_t parts, double end, double again) { return end * (1 + static_cast<double>(parts - 1) * again); }
  // How many rows the last context has read at the end, if each takes the next part as soon as it is free. To count rounds of equal parts
  // is not enough: a small row group at the end of a file, as most writers leave it, would count as a whole round.
  double End(uint64_t parts) {
    std::ranges::fill(ends_, 0);
    for (const auto rows : rows_) {
      const auto count = PartsOfSize(rows, most_, parts);
      for (uint64_t i = 0; i < count; ++i) {
        std::ranges::pop_heap(ends_, std::greater{});
        ends_.back() += static_cast<uint64_t>(rows) / count + (i < static_cast<uint64_t>(rows) % count);
        std::ranges::push_heap(ends_, std::greater{});
      }
    }
    return static_cast<double>(std::ranges::max(ends_));
  }
  const std::span<const int64_t> rows_;
  const int64_t most_;
  std::vector<uint64_t> ends_;  // Of each context, as a heap with the first one in front.
  const uint64_t usual_;
  uint64_t best_;
  const double usual_end_;
  double best_end_;
};

void State::PlanRanges(size_t contexts, std::span<const ScanKeyFilter> keys, const ScanProjection& projection) {
  const auto part_bytes = projection.part_bytes;
  // A fetch reads few rows, and more readers than this only get in each other's way.
  if (plan_.positions) contexts = std::min<size_t>(contexts, 32);
  const auto& groups = plan_.metadata.groups;
  auto split = [&](size_t g, uint64_t count, bool located) {
    const uint64_t rows = groups[GroupAt(g)].rows, step = rows / count, extra = rows % count;
    auto* marks = located && count > 1
        ? &page_marks_.try_emplace(GroupAt(g), selected_.size() * (count - 1)).first->second : nullptr;
    for (uint64_t i = 1; i < count; ++i) {
      const auto row = static_cast<int64_t>(step * i + std::min(extra, i));
      boundaries_.push_back({g + boundaries_.size() + 1, row});
      if (marks) for (size_t c = 0; c < selected_.size(); ++c) (*marks)[c * (count - 1) + i - 1].row = row;
    }
  };
  // A hint that excludes no row group seldom has anything to say, so the scan goes on as without it.
  const bool filters = !predicates_.empty() || !keys.empty() || (!hints_.empty() && std::ranges::any_of(groups, [&](const RowGroup& group) {
    return !MayMatch(plan_.Layout(group), group, selected_, hints_);
  }));
  // How many parts the group has if a context may read so much ahead. If the pages are not known, each part walks over all of them
  // before its own, and a filter can leave so little to do that this takes longer than all the rest. `located` says that contexts
  // can find the pages at once although the group has no index.
  const auto parts_of = [&](const RowGroup& group, bool located) -> uint64_t {
    return group.indexed || located || !filters ? plan_.PartsAhead(group, selected_, part_bytes, contexts, located) : 1;
  };
  // Divides the groups that `survives` names. `count_of` says into how many parts, see parts_of.
  const auto split_all = [&](const auto& survives, const auto& count_of) {
    std::pmr::vector<size_t> large(&resource_), unindexed(&resource_);
    for (size_t g = 0; g < groups.size(); ++g) {
      const auto& group = groups[GroupAt(g)];
      if (count_of(group, !group.indexed) < 2 || !survives(group)) continue;
      large.push_back(g);
      if (!group.indexed) unindexed.push_back(g);
    }
    // Without an index they go from header to header. If these are not in memory, each one is a read that waits for the last one.
    const bool in_memory = !plan_.positions && !unindexed.empty() && SeemInMemory(unindexed);
    for (const auto g : large) {
      const auto& group = groups[GroupAt(g)];
      const bool located = !group.indexed && in_memory;
      split(g, count_of(group, located), located);
    }
  };
  // All contexts have a row group to read, but few of these fit in memory at once.
  const auto split_ahead = [&](const auto& survives) {
    if (!part_bytes) return;
    parts_ahead_ = true;
    split_all([&](const RowGroup& group) { return group.ordinal < end_row_ && survives(group); }, parts_of);
  };
  // With more row groups than this for each context, the last ones make little difference.
  const size_t few = plan_.positions || contexts <= 2 ? contexts / 2 : 4 * contexts;
  if (groups.size() > few && !filters && !plan_.positions) return split_ahead([](const RowGroup&) { return true; });
  GroupStats stats;
  auto survives = [&](const RowGroup& group) {
    const auto& layout = plan_.Layout(group);
    stats.Begin(group);
    return (plan_.positions ? !PositionsIn(group, 0, group.rows).empty() : plan_.VisibleRows(group) > 0) &&
           MayMatch(layout, group, selected_, predicates_, &stats) && MatchesKeys(layout, group, selected_, keys) &&
           MayMatch(layout, group, selected_, hints_, &stats) &&
           HasSummary(group, stats) != Known::Yes;
  };
  // Keep the original tickets for pruned groups so they still advance source order.
  std::pmr::vector<int64_t> surviving(&resource_);
  std::pmr::vector<const RowGroup*> survived(&resource_);
  for (const auto& group : groups) {
    if (!survives(group)) continue;
    if (surviving.size() == few) return split_ahead(survives);
    surviving.push_back(group.rows);
    survived.push_back(&group);
  }
  const auto survivors = surviving.size();
  if (!survivors) return;
  // Two contexts decompress the page at a boundary, and each decodes the dictionaries anew. Without the dictionaries in this, files with very
  // large ones took up to eight times as long. With both at twice their bytes, 32 threads gained nothing from 24 row groups, and now a fifth.
  // A file that has none of the columns has no pages either.
  const auto repeats = [&](const auto& paging) {
    return 1 / static_cast<double>(std::max<uint64_t>(paging.pages, 1)) + static_cast<double>(paging.dictionaries) / static_cast<double>(std::max<uint64_t>(paging.stored, 1));
  };
  const auto usual = std::max<uint64_t>(1, contexts / survivors);
  const auto shared_bytes = plan_.SharedPartBytes(budget_->state()->limit, contexts);
  std::optional<EvenParts> division;
  // Behind a limit, more readers would read rows that nobody needs. And an application that reads its files itself gets no further requests.
  // Files can have several writers, so some row groups from all of them decide together, and each one is asked again below.
  if (contexts > 2 && !plan_.positions && !plan_.ReadsHostFiles() && end_row_ == UINT64_MAX && wanted_rows_ == UINT64_MAX && !projection.stops_early) {
    double again = 0, rows = 0;
    uint64_t most = 1;
    const auto looks = std::min<size_t>(survivors, 16);
    for (size_t look = 0; look < looks; ++look) {
      const auto& group = *survived[look * survivors / looks];
      const auto paging = plan_.PagingOf(group, selected_);
      if (!paging.pages) continue;
      again += repeats(paging) * static_cast<double>(group.rows), rows += static_cast<double>(group.rows);
      most = std::max(most, plan_.PartsShared(group, selected_, shared_bytes, true));
    }
    division.emplace(surviving, contexts, usual, most, again / std::max(rows, 1.));
  }
  const auto even = division ? division->best() : usual;
  if (survivors > contexts / 2 && even == usual) return split_ahead(survives);
  // While other queries have work, each context takes the rest of its row group, or as much as it would otherwise.
  parts_ahead_ = survivors > contexts / 2;
  if (even != usual) usual_parts_ = usual;
  // Whether the rows that pass may all lie in one place. That is so if a condition chooses by a column with long runs of equal values, as in
  // a file that is sorted by it. Of parts with equally many rows, most have next to nothing to do then, and the others decide how long it
  // takes.
  const auto in_one_place = [&](const RowGroup& group) {
    bool runs = false;
    const auto look = [&](size_t column) {
      if (group.MadeUp(selected_[column])) return;
      const auto range = group.Column(selected_[column]);
      runs |= range.length > 0 && range.length * 64 < group.rows && range.lower != range.upper;
    };
    for (const auto& key : keys) {
      const auto c = selected_[key.column];
      const auto range = group.Column(c);
      const auto bounds = IntegerBounds(range, plan_.Layout(group).encodings[c], plan_.schema().fields[c].type);
      const bool all_pass = range.null_count == 0 && bounds && key.filter->covers(bounds->first, bounds->second);
      if (!all_pass) look(key.column);
    }
    for (const auto& predicate : predicates_) {
      if (runs) break;
      const auto negation = Negation(predicate);
      if (!negation || !NoneMatches(plan_.Layout(group), group, selected_, *negation)) VisitColumnRefs(*predicate, look);
    }
    return runs;
  };
  split_all(survives, [&](const RowGroup& group, bool located) {
    // To walk to the pages of a part takes a read for each header if the file is not in memory.
    if (parts_ahead_ && !group.indexed && !located) return part_bytes ? parts_of(group, located) : 1;
    auto most = usual;
    if (even != usual)
      // Without an index of the pages of each column, every part walks over those of the others.
      if (const auto paging = plan_.PagingOf(group, selected_); (paging.indexed || located) && division->Pays(repeats(paging))) most = division->Of(group.rows);
    // Contexts that are done early take further parts. But two of them decompress each page at a boundary, as for PartsAhead. That is up to
    // a fifth more CPU time. With a boundary for eight pages it was less, but one query lost more than half of what it gains. With one or
    // two contexts there is next to nothing to share out, and the parts took up to 13 % longer.
    if (contexts > 2 && (most > 1 || !parts_ahead_) && in_one_place(group)) most = std::clamp(1 + plan_.PagingOf(group, selected_).pages / 3, most, 3 * most);
    const auto count = std::min(plan_.PartsShared(group, selected_, shared_bytes, located), most);
    // A context that has read as far ahead as it may waits for those before it. So a part must not be longer than that.
    return part_bytes && (parts_ahead_ || !projection.keeps_rows) ? std::max(count, parts_of(group, located)) : count;
  });
}

// Looks at eight places in the columns that the scan reads, of 16 of these row groups at most. Opening a thousand files would take
// longer than some queries.
bool State::SeemInMemory(std::span<const size_t> unindexed) const {
  if (nested_selected_ || plan_.ReadsHostFiles()) return false;
  const auto looks = std::min<size_t>(unindexed.size(), 16);
  for (size_t look = 0; look < looks; ++look) try {
    const auto& group = plan_.metadata.groups[GroupAt(unindexed[look * unindexed.size() / looks])];
    std::shared_ptr<LocalFile> opened;  // Of several local files each reader opens its own.
    const File* file = plan_.file.get();
    if (!file) {
      const auto& part = *plan_.bound->parts[group.file_index];
      if (part.file) file = part.file.get();
      else file = (opened = OpenPart(part)).get();
    }
    if (!file->CanReadAvailable()) return false;
    for (size_t i = 0; i < 8; ++i) {
      const auto c = selected_[i * selected_.size() / 8];
      if (group.MadeUp(c)) continue;
      const auto& column = group.Column(c);
      std::byte one;
      if (column.length <= 0 || !file->ReadAvailable(column.offset + (column.length - 1) / 7 * i, {&one, 1})) return false;
    }
  } catch (const EngineError&) {
    return false;  // Something is wrong with the file. Its reader says so.
  }
  return true;
}

std::optional<State::Range> State::RangeAt(size_t ticket) const {
  if (ticket >= plan_.metadata.groups.size() + boundaries_.size()) return {};
  Range range{ticket, 0, 0, false};
  if (!boundaries_.empty()) {
    const auto next = std::ranges::upper_bound(boundaries_, ticket, {}, &RangeBoundary::ticket);
    range.group -= next - boundaries_.begin();
    if (next != boundaries_.begin() && (next - 1)->ticket == ticket) range.begin = (next - 1)->row;
    if (next != boundaries_.end() && next->ticket == ticket + 1) range.end = next->row;
  }
  range.group = GroupAt(range.group);
  range.split = range.begin || range.end;
  if (!range.end) range.end = plan_.metadata.groups[range.group].rows;
  return range;
}

// How many contexts may ask the application for rows now.
size_t State::Readers(const QueryState& query) const {
  if (!times_->AreLong()) return std::min(threads_, query.UsualContexts());
  return caller_may_stop_ ? std::min(threads_, query.WantedContexts()) : threads_;
}

// Whether this context should not begin a part now: more requests to the application would gain nothing, or the caller
// may not want more rows. With nothing left to take, it has to find that out, because a scan ends when all contexts have.
bool State::IsSurplus(const QueryState& query, std::size_t index) const {
  if (!host_reads_) return false;
  const bool gains_nothing = index >= query.UsualContexts() && index >= Readers(query);
  return (gains_nothing || (caller_may_stop_ && !query.MayBeginPart())) && NextPart(false).range;
}

bool State::HasToRest(const QueryState& query, std::size_t index) const {
  if (index >= contexts_.size()) return false;
  const auto& context = contexts_[index];
  if (context.rests) return context.rests == counts_->room.load(std::memory_order_seq_cst);
  // One that has read says first that it does not go on, see ReadNext().
  return !context.counted && IsSurplus(query, index);
}

// With `larger`, this takes those behind it in its row group as well: all that were made to read ahead, and otherwise about
// as many rows as a part has whose bytes do not count. One reader does with less work what several do sooner.
State::Part State::NextPart(bool larger) const {
  const auto ticket = next_ticket_.load(std::memory_order_seq_cst);
  Part part{ticket, ticket + 1, RangeAt(ticket)};
  auto& range = part.range;
  if (range && plan_.metadata.groups[range->group].ordinal + range->begin >= end_row_) range.reset();
  if (range && larger && range->split) {
    const auto rows = static_cast<uint64_t>(plan_.metadata.groups[range->group].rows);
    const auto by_rows = rows / (1 + (rows - 1) / plan_.range_rows), by_parts = usual_parts_ ? rows / usual_parts_ : 0;
    const auto enough = parts_ahead_ ? rows : std::max(by_rows, by_parts);
    while (range->end < rows) {
      const auto more = RangeAt(part.next);
      // There must be no more readers than usual, so for these a part more is better than one less.
      const auto half = by_parts > by_rows ? 0 : (more->end - more->begin) / 2;
      if (range->end - range->begin + half >= enough) break;
      range->end = more->end;
      ++part.next;
    }
    range->split = range->begin || range->end < rows;
  }
  return part;
}

// Whether the next rows of this context are not needed any more. Once that is so, it stays so.
bool State::PastEnd(const Context& context) const {
  return wanted_rows_ != UINT64_MAX &&
      plan_.metadata.groups[context.group].ordinal + context.row >= end_row_.load(std::memory_order_relaxed);
}

// Of the batch before `end`, this many rows pass the filter. Their other columns have not been read yet. What comes behind as
// many rows as the consumer takes is not needed, whatever is still found before it.
void State::CountFound(uint64_t end, uint64_t rows) {
  if (wanted_rows_ == UINT64_MAX || !rows) return;
  std::lock_guard lock(found_mutex_);
  if (end > end_row_.load(std::memory_order_relaxed)) return;
  try {
    found_.insert(std::ranges::upper_bound(found_, end, {}, &Found::end), {end, rows});
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
    return;  // Without the memory to count them, the scan only reads more.
  }
  found_rows_ += rows;
  if (found_rows_ < wanted_rows_) return;
  for (; found_rows_ - found_.back().rows >= wanted_rows_; found_.pop_back()) found_rows_ -= found_.back().rows;
  end_row_.store(found_.back().end, std::memory_order_relaxed);
}

bool State::Claim(Context& context, const Part& part) {
  auto ticket = part.ticket;
  if (!next_ticket_.compare_exchange_strong(ticket, part.next, std::memory_order_seq_cst, std::memory_order_relaxed)) return false;
  const auto& range = *part.range;
  if (!range.begin) CheckEmptyBefore(range.group);
  context.group = range.group;
  context.begin = range.begin;
  context.end = range.end;
  context.split = range.split;
  return true;
}

ReaderNeeds State::Needs(const Range& range) const {
  const auto rows = range.end - range.begin, batch = std::min<uint64_t>(rows, 32768);
  auto needs = plan_.ReaderBytes(plan_.metadata.groups[range.group], selected_, eager_columns_, rows);
  // The numbers of the rows that a condition leaves. And their places, which take more in the next stage than narrow values.
  if (!predicates_.empty() || cutoff_ || text_cutoff_) needs.all += batch * sizeof(uint32_t);
  if (const auto places = batch * sizeof(uint64_t); passes_places_ && places > needs.passing) {
    needs.all += places - needs.passing;
    needs.passing = places;
  }
  const auto made = needs.rows * made_row_bytes_;
  needs.all += made;
  needs.batch += made;
  if (batch_waits_) needs.all += needs.batch;
  return needs;
}

// What so many rows take once they have been read. Texts are as long as they are on average.
uint64_t State::RowBytes(const ReaderNeeds& needs, uint64_t rows) const {
  return static_cast<uint64_t>(std::min(static_cast<double>(needs.batch) / static_cast<double>(needs.rows) * static_cast<double>(rows), 1e15));
}

bool State::HasRoom(uint64_t needed, uint64_t starting, const ReaderNeeds& needs) const {
  auto& state = *budget_->state();
  const uint64_t free = state.Available(), limit = state.limit;
  if (limit - limit / 8 >= needed + needs.all + ConsumerNeeds(needs) &&
      free - free / 8 >= starting + needs.all + std::max(needs.all, counts_->passing.load(std::memory_order_seq_cst))) return true;
  // The memory of some queries is set aside before they start, and it is enough for all contexts.
  std::lock_guard lock(state.ledger->mutex);
  return state.reservation < state.limit;
}

bool State::OneMoreCanWait(size_t index, uint64_t rows) const {
  if (index >= contexts_.size()) return true;  // It gets no rows.
  const uint64_t limit = budget_->state()->limit;
  const auto& needs = contexts_[index].needs;
  return limit - limit / 8 >= counts_->needed.load(std::memory_order_relaxed) + RowBytes(needs, rows + needs.rows) + ConsumerNeeds(needs);
}

// The next part if a context may take it. Each one holds the pages and the values that it works on. So a further one
// starts only if there is room for that beside what the others will still take. The first one starts without room too, but
// not before the rows of those before it are out of the way. Nobody waits with a part in hand: the parts are taken in the
// order of their rows, which a stage can need.
std::optional<State::Part> State::MayRead(Context& context, bool larger) {
  EndRead(context);
  if (std::exchange(context.rests, std::nullopt)) counts_->resting.fetch_sub(1, std::memory_order_seq_cst);
  for (bool noted = false;;) {
    const auto room = counts_->room.load(std::memory_order_seq_cst);
    const auto part = NextPart(larger);
    context.needs = part.range ? Needs(*part.range) : ReaderNeeds{};
    context.counted = true;
    context.starting = context.needs.all;
    const bool first = counts_->readers.fetch_add(1, std::memory_order_seq_cst) == 0;
    const auto needed = counts_->needed.fetch_add(context.needs.all, std::memory_order_seq_cst);
    const auto starting = counts_->starting.fetch_add(context.starting, std::memory_order_seq_cst);
    if (!part.range || (first && !counts_->InUse()) || HasRoom(needed, starting, context.needs)) {
      if (noted) counts_->resting.fetch_sub(1, std::memory_order_seq_cst);
      return part;
    }
    context.counted = false;
    counts_->needed.fetch_sub(context.needs.all, std::memory_order_seq_cst);
    counts_->starting.fetch_sub(std::exchange(context.starting, 0), std::memory_order_seq_cst);
    // If all others have ended meanwhile, nobody would wake this one but the step that works on the last of their rows.
    if (counts_->readers.fetch_sub(1, std::memory_order_seq_cst) == 1) {
      counts_->held_back.store(true, std::memory_order_seq_cst);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      if (!counts_->InUse()) continue;
    }
    if (noted) {
      context.rests = room;
      return {};
    }
    // Look again once the others can see that somebody rests.
    counts_->resting.fetch_add(1, std::memory_order_seq_cst);
    noted = true;
  }
}

bool State::EndRead(Context& context) {
  if (!std::exchange(context.counted, false)) return false;
  // One that has returned rows is not starting any more, see Next().
  if (const auto starting = std::exchange(context.starting, 0)) counts_->starting.fetch_sub(starting, std::memory_order_seq_cst);
  else counts_->passing.fetch_sub(context.needs.passing, std::memory_order_seq_cst);
  counts_->needed.fetch_sub(context.needs.all, std::memory_order_seq_cst);
  return counts_->readers.fetch_sub(1, std::memory_order_seq_cst) == 1;
}

// Wakes the contexts that wait for room if one of them may go on now, or if there is nothing left for them. If nobody
// reads, one of them goes on without room, because nobody else would wake them.
void State::NoteRoom(QueryState& query, bool nobody_reads) {
  if (!counts_->resting.load(std::memory_order_seq_cst)) return;
  const auto part = NextPart(query.OthersWork());
  if (!nobody_reads && part.range && !HasRoom(counts_->needed.load(std::memory_order_seq_cst), counts_->starting.load(std::memory_order_seq_cst), Needs(*part.range))) return;
  counts_->room.fetch_add(1, std::memory_order_seq_cst);
  query.Wake();
}

// Lets each column of a context read just the pages of `selection`, as far as the index names them.
void State::UsePages(Context& context) {
  for (size_t i = 0; i < selected_.size(); ++i) {
    auto& cursor = context.columns[i];
    const auto& pages = context.selection->locations[i];
    if (pages.empty() || cursor.reader.constant() || cursor.reader.made_up()) continue;
    if (context.split) cursor.reader.StartAt(context.begin, cursor.input.UseRange(pages, context.begin, context.end));
    else cursor.input.UseLocations(pages);
  }
}

std::optional<uint64_t> State::NextOrdinal(size_t index) const {
  if (index >= contexts_.size()) return no_more_rows;
  const auto& context = contexts_[index];
  if (context.stays != Context::Stays::No) return plan_.metadata.groups[context.group].ordinal + context.begin;
  if (context.active && context.row != context.end) return plan_.metadata.groups[context.group].ordinal + context.row;
  if (!order_.empty()) return {};
  auto ticket = next_ticket_.load(std::memory_order_relaxed);
  auto range = RangeAt(ticket);
  while (range && range->begin == range->end) range = RangeAt(++ticket);
  if (!range) return no_more_rows;
  const auto ordinal = plan_.metadata.groups[range->group].ordinal + range->begin;
  return wanted_rows_ != UINT64_MAX && ordinal >= end_row_.load(std::memory_order_relaxed) ? no_more_rows : ordinal;
}

std::optional<uint64_t> State::WaitsForRow(size_t index, uint64_t ordinal, size_t more) const {
  if (index >= contexts_.size()) return {};
  const auto& context = contexts_[index];
  const bool has_part = context.stays != Context::Stays::No || (context.active && context.row != context.end);
  if (has_part || !context.blocking_io.preferred() || !order_.empty()) return {};
  const auto taken = next_ticket_.load(std::memory_order_relaxed);
  if (taken < more || !RangeAt(taken)) return {};
  // If `ended` parts have ended, it goes on with taken - ended < more + ended.
  const auto ended = (taken - more) / 2 + 1;
  const auto first_open = RangeAt(ended);
  const auto row = plan_.metadata.groups[first_open->group].ordinal + first_open->begin;
  return row > ordinal ? std::optional(row) : std::nullopt;
}

// A file without rows has nothing to claim, but may have got some. The first context at the
// end of the scan looks at all of these, and the query cannot finish before it.
void State::CheckEmpty() {
  if (checked_.empty() || empty_checked_.exchange(true, std::memory_order_relaxed)) return;
  for (const auto& part : plan_.bound->parts)
    if (part->empty) part->CheckVersion();
}

// Rows that these files have got would come before the ones of this row group. The scan can end before
// CheckEmpty, at a limit, but never without the check of a file whose rows it would need.
void State::CheckEmptyBefore(size_t group) {
  if (checked_.empty()) return;
  const auto& groups = plan_.metadata.groups;
  const auto file = groups[group].file_index;
  // The next file with rows looks at all of these at once.
  if (plan_.bound->parts[file]->empty || (group && groups[group - 1].file_index == file)) return;
  for (auto f = file; f-- && plan_.bound->parts[f]->empty;) plan_.bound->parts[f]->CheckVersion();
}

// Without a look at its data a row group can be excluded or its rows counted. Then
// nothing has opened its file, which compares the versions.
void State::CheckUnopened(const Context& context) {
  if (checked_.empty()) return;
  const auto file = plan_.metadata.groups[context.group].file_index;
  const auto& part = *plan_.bound->parts[file];
  if (context.file && context.partition == &part) return;
  std::atomic_ref checked(checked_[file]);
  if (checked.load(std::memory_order_relaxed)) return;
  part.CheckVersion();
  checked.store(1, std::memory_order_relaxed);
}

uint64_t State::ReductionWorkingBytes(uint64_t cap) const {
  return parquet_scan::ReductionWorkingBytes(plan_, selected_, eager_columns_,
                                             output_columns_.size(), threads_, cap);
}

uint64_t ReductionWorkingBytes(const Plan& plan,
    std::span<const std::size_t> selected, std::size_t eager_columns,
    std::size_t output_columns, std::size_t contexts, uint64_t cap) {
  const auto& metadata = plan.metadata;
  for (auto c : selected) if (metadata.schema.fields[c].type.has_byte_offsets() || metadata.schema.fields[c].type.is_nested()) return cap;
  uint64_t largest_group = 0;
  for (const auto& group : metadata.groups) {
    if (!group.rows) continue;
    WorkingBound pages(cap);
    for (auto c : selected) {
      const auto& column = group.Column(c);
      if (!group.MadeUp(c)) column.Validate(group.rows, plan.Layout(group).footer_start);
      if (column.codec != Codec::Uncompressed || plan.Layout(group).encodings[c].stored) return cap;
      // Dictionary, current page, unread window and replacement can overlap.
      pages.Add(static_cast<uint64_t>(column.length), 4);
      if (group.indexed) {
        const auto& indexes = group.Indexes(c);
        // Each compact location requires at least four bytes. Its statistics,
        // cursor and row-range storage may coexist with both wire blocks.
        if (indexes.offsets.valid(plan.Layout(group).footer_start)) pages.Add(indexes.offsets.length, 40);
        if (indexes.bounds.valid(plan.Layout(group).footer_start))
          pages.Add(indexes.bounds.length);
      }
    }
    largest_group = std::max(largest_group, pages.bytes());
  }
  WorkingBound per_context(cap);
  per_context.Add(largest_group);
  per_context.Add(selected.size(), 3 * sizeof(ColumnCursor));
  per_context.Add(eager_columns, 3 * sizeof(Column));
  per_context.Add(output_columns, 3 * sizeof(Column));
  constexpr uint64_t rows = 32768;
  per_context.Add(rows, 3 * (sizeof(int16_t) + sizeof(uint32_t)));
  // The rows to see, as positions or as a mask.
  if (plan.hidden) per_context.Add(rows, 3 * (sizeof(uint32_t) + 1));
  // Filter and hydrated payloads coexist until the next Next call.
  const auto decoded = rows * sizeof(Int128) + (rows + 7) / 8;
  per_context.Add(eager_columns, decoded);
  per_context.Add(output_columns, decoded);
  // A context reads ahead with a quarter of what it has left, and no more than the group has. See WindowBytes().
  if (plan.ReadsHostFiles()) per_context.Add(std::min<uint64_t>(2 * HostReadAhead().window, largest_group));
  WorkingBound total(cap);
  total.Add(contexts, per_context.bytes());
  return total.bytes();
}

#if defined(__APPLE__)
void State::PlanReadGroup(Context& context) {
  context.group_bytes = 0;
  context.has_body = false;
  if (nested_selected_ || !adaptive_io_ || selected_.size() < 2 || selected_.size() > 32768) return;
  if (std::ranges::any_of(context.columns, [](const auto& column) { return column.reader.constant(); })) return;
  // Reuse bounded row scratch for physical order, independent of projection.
  auto& order = context.indices;
  order.resize(selected_.size());
  std::iota(order.begin(), order.end(), 0);
  std::sort(order.begin(), order.end(), [&](auto a, auto b) {
    return context.chunks[a].offset < context.chunks[b].offset;
  });
  const auto begin = context.chunks[order.front()].offset;
  auto end = begin;
  for (auto c : order) {
    const auto& column = context.chunks[c];
    if (column.offset != end || column.length > (4U << 20) - (end - begin)) {
      order.clear();
      return;
    }
    end += column.length;
    context.has_body |= column.length > PageInput::kLookahead;
  }
  order.clear();
  context.group_begin = begin;
  context.group_bytes = end - begin;
}

bool State::TryReadGroup(Context& context) {
  if (!context.group_bytes || !prefer_range_.load(std::memory_order_relaxed)) return false;
  if (context.io_query->IsTerminal()) return true;
  // Allocate only after an I/O slot is admitted; pending probes remain private.
  context.group_buffer = MutableBuffer::Allocate(budget_, context.group_bytes);
  context.file->Read(context.group_begin, {context.group_buffer.data(), context.group_buffer.size()});
  context.range_read = true;
  return true;
}

void State::StartRead(QueryState& query, std::size_t index) {
  auto& context = contexts_[index];
  context.reading = true;
  context.io_query = &query;
  query.StartIO(Caller(index), [this, &context] {
    if (context.io_query->IsTerminal()) return;
    context.OpenForRead();
    for (auto& column : context.columns) {
      if (context.io_query->IsTerminal() || TryReadGroup(context)) return;
      if (!column.input.pending()) continue;
      auto bytes = column.input.read_buffer();
      const auto before = adaptive_io_ ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
      context.file->Read(column.input.read_offset(), bytes);
      if (adaptive_io_) {
        context.blocking_io.Observe(std::chrono::steady_clock::now() - before);
        if (context.blocking_io.preferred()) prefer_range_.store(true, std::memory_order_relaxed);
      }
    }
    // Complete tiny columns already fit in their probes; do not reread them.
    if (context.has_body) TryReadGroup(context);
  });
}
#endif

// A fused reduction consumes source-positioned columns. Find the first
// surviving row without expanding the whole mask to a selection vector.
std::optional<uint32_t> FirstRangeMatch(const ScanWork& work, std::span<const Column> input, uint32_t count) {
  ProfileScope filter(work.filter_profile);
  const auto& plan = *work.filter_plan;
  auto ranges = BindRanges(plan, input, 0);
  if (ranges.predicates != plan.predicates.size()) {
    const auto& e = *plan.predicates.front();
    if (plan.predicates.size() != 1 || (e.op != Op::Equal && e.op != Op::Less) ||
        e.left->op != Op::Column || e.left->type != Type::Int64 || e.right->op != Op::Literal)
      return {};
    const auto& col = input[e.left->column];
    auto value = e.right->value;
    if (e.op == Op::Less && value == INT64_MIN) return count;
    ranges.columns[0] = {col.values.data() + col.offset * 8,
        col.validity.size() ? reinterpret_cast<const uint8_t*>(col.validity.data()) : nullptr, col.offset, 8,
        e.op == Op::Equal ? value : INT64_MIN, e.op == Op::Equal ? value : value - 1};
    ranges.size = 1;
  }
  for (uint32_t row = 0; row < count; row += 64) {
    auto n = std::min(64u, count - row);
    uint64_t mask = RangeMask(ranges.columns[0], row, n);
    for (size_t c = 1; c < ranges.size && mask; ++c) mask &= RangeMask(ranges.columns[c], row, n);
    if (mask) return row + std::countr_zero(mask);
  }
  return count;
}

// A filter batch can exclude whole payload pages even when its min/max bounds
// overlap every page. Read optional offsets only after observing such a gap.
bool State::StartPayloadIndex(QueryState& query, size_t index, Context& context,
                              std::span<ColumnCursor> payload, uint64_t skip_rows) {
  if (std::ranges::all_of(payload, [&](const auto& c) { return c.reader.PageRowsLeft() >= skip_rows; }))
    return false;
  context.checked_payload_index = true;
  const auto& group = plan_.metadata.groups[context.group];
  const auto columns = std::span(selected_).subspan(payload.data() - context.columns.data(), payload.size());
  if (context.skips_index || std::ranges::none_of(columns, [&](size_t c) {
        return group.Indexes(c).offsets.valid(context.layout->footer_start);
      })) return false;
  StartStorageRead(query, index, context, [this, &query, &context, &group, columns, payload] {
    context.OpenForRead();
    auto& selection = context.selection.emplace(&resource_);
    try {
      FetchIndexes(query, context, group, columns, 0);
      selection.ranges.emplace_back(0, group.rows);
      selection.locations.resize(columns.size());
      for (size_t i = 0; i < columns.size(); ++i) {
        const auto c = columns[i];
        ReadLocations(*context.file, group.Column(c), group.Indexes(c),
                      context.layout->footer_start, group.rows, selection.locations[i]);
      }
    } catch (const EngineError& error) {
      if (!context.CanIgnore(error)) throw;
      context.selection.reset();
      return;
    }
    context.interval = 0;
    bool indexed = false;
    for (size_t i = 0; i < payload.size(); ++i) {
      auto& column = payload[i];
      if (column.reader.made_up()) continue;
      column.input.UseRemainingLocations(selection.locations[i], context.payload_row + column.reader.PageRowsLeft());
      indexed |= column.input.indexed_pages_left() != 0;
    }
    if (!indexed) context.selection.reset();
  });
  return true;
}

bool State::BindNegations() {
  for (const auto& predicate : predicates_)
    if (!negations_.emplace_back(Negation(predicate))) return false;
  return true;
}

// Whether the dictionary can prove the bounds of the column. If it is clearly smaller than the column, a look into it takes the place of
// the request for the column. Even for a few hundred rows it costs less than to read them.
static bool NeedsEntries(const ColumnRange& stats, ValueEncoding encoding, Type type) {
  constexpr FloatEntries best{.zero = true};
  return type.is_floating() && 2 * stats.dictionary_bytes <= stats.length && !ExtremeFloats(stats, encoding, type, nullptr) &&
         ExtremeFloats(stats, encoding, type, &best);
}

// A bound counts only if it is a value of the column. Nobody looks at the pages then, so damage to them stays unnoticed.
State::Known State::HasSummary(const RowGroup& group, GroupStats& kept, Context* context) const {
  if (!summarizes_ || !group.rows) return Known::No;
  if (plan_.VisibleRows(group) != uint64_t(group.rows)) return Known::No;  // They describe the hidden rows as well.
  const auto& layout = plan_.Layout(group);
  if (!std::ranges::all_of(negations_, [&](const auto& e) { return NoneMatches(layout, group, selected_, *e, &kept); })) return Known::No;
  if (context) context->tellable.assign(summaries_.size(), false);
  const bool looked = context && !context->entries.empty(), may_look = !looked && LooksPay();
  bool all = true, some = false, entries = false;
  for (size_t i = 0; i < summaries_.size(); ++i) {
    const auto& [c, need] = summaries_[i];
    const auto type = layout.schema.fields[c].type;
    if (type.is_nested()) return Known::No;  // Nothing can be told of the others then, as each of them has a place in the summary.
    const auto stats = kept.Column(c);
    // Nobody knows in which part of a split row group the NULLs are.
    const bool counted = !need.count || (stats.null_count >= 0 && !(context && context->split && stats.null_count && stats.null_count != group.rows));
    bool known = counted;
    if (need.extremes && stats.null_count == group.rows) {
      known = known && !stats.lower && !stats.upper;
    } else if (need.extremes && type.is_floating()) {
      const auto encoding = layout.encodings[c];
      if (!ExtremeFloats(stats, encoding, type, looked && context->entries[i] ? &*context->entries[i] : nullptr)) {
        entries |= counted && may_look && NeedsEntries(stats, encoding, type);
        known = false;
      }
    } else if (need.extremes) {
      known = known && (type.has_byte_offsets() ? ExtremeStrings(stats, type).has_value() : ExtremeNumbers(stats, layout.encodings[c], type).has_value());
    }
    all &= known;
    // The rows that are read count themselves, and a reader can deliver one value for all of them.
    const bool one_value = type.integer_bits() >= 32 || type.is_floating() || type == Type::Date32 || type == Type::Date64() || type.has_unit() || type.id() == TypeId::Decimal128;
    if (!context || !known || !need.extremes || (need.count && stats.null_count) || stats.null_count == group.rows || !one_value) continue;
    some = context->tellable[i] = true;
  }
  return entries ? Known::WithEntries : all ? Known::Yes : some ? Known::Some : Known::No;
}

// Checks Bloom filters for `group` before opening its column chunks.
// Returns nullopt if the group should be scanned, Skipped if excluded, or Waiting while reading.
std::optional<ScanResult> State::CheckBloom(QueryState& query, std::size_t index, Context& context,
                                            const RowGroup& group, const FileLayout& layout) {
  const auto g = context.group;
  for (;;) {
    const auto st = bloom_states_[g].load(std::memory_order_acquire);
    if (st == kBloomKeep) return std::nullopt;
    if (st == kBloomPrunedUncounted || st == kBloomPrunedCounted) {
      CountBloomPruned(g);
      return ScanResult{ScanStatus::Skipped, {}, static_cast<uint64_t>(context.end - context.begin),
                        group.ordinal + context.begin};
    }
    if (st == kBloomLoading) {
      context.stays = Context::Stays::BloomWait;
      return ScanResult{ScanStatus::Waiting, {}, 0};
    }
    if (!layout.columns->has_bloom()) {
      bloom_states_[g].store(kBloomKeep, std::memory_order_release);
      return std::nullopt;
    }
    auto* cache = layout.columns->bloom_cache();
    auto sat_add = [](int64_t a, int64_t b) noexcept { return b > INT64_MAX - a ? INT64_MAX : a + b; };
    bool need_io = false;
    int64_t batch_lo = INT64_MAX, batch_hi = 0, claimed_avoidable = 0;
    for (const auto& clause : bloom_clauses_) {
      const size_t c = selected_[clause.slot];
      if (group.MadeUp(c)) continue;
      const auto& source = layout.columns->source(c);
      if (source.leaves.size() != 1) continue;
      const auto bt = source.leaves.front().bloom_type;
      if (!HasInDomainCandidate(clause, bt)) continue;
      const auto desc = group.Bloom(c);
      if (!desc.valid(layout.footer_start)) continue;
      if (cache) {
        if (const auto cached = cache->Find(group.index, source.leaves.front().slot)) {
          if (cached->unusable) continue;
          if (!ClauseMayMatchBloom(clause, layout, c, {cached->bitset.get(), cached->num_bytes})) {
            uint8_t expected = kBloomUnchecked;
            if (!bloom_states_[g].compare_exchange_strong(expected, kBloomPrunedUncounted, std::memory_order_release)) continue;
            CountBloomPruned(g);
            return ScanResult{ScanStatus::Skipped, {}, static_cast<uint64_t>(context.end - context.begin),
                              group.ordinal + context.begin};
          }
          continue;
        }
      }
      const auto chunk = context.stats.Column(c);
      const int64_t chunk_len = std::min<int64_t>(chunk.length, layout.footer_start);
      if (chunk_len <= 0) continue;
      // Smaller read comes first when a complete dictionary could also rule out the group.
      if (SkipsRejectedPages(clause.slot) && chunk.full_dictionary && chunk.dictionary_bytes > 0) {
        if (desc.has_length && desc.length >= chunk.dictionary_bytes) continue;
        if (!desc.has_length && static_cast<int64_t>(kBloomHeaderProbeBytes) >= chunk.dictionary_bytes) continue;
      }
      const int64_t min_read = desc.has_length ? desc.length : static_cast<int64_t>(kBloomHeaderProbeBytes);
      if (min_read * 2 > chunk_len) continue;
      need_io = true;
      claimed_avoidable = std::max(claimed_avoidable, chunk_len);
      if (desc.has_length) {
        batch_lo = std::min(batch_lo, desc.offset);
        batch_hi = std::max(batch_hi, desc.offset + desc.length);
      }
    }
    if (!need_io || !BloomPays()) {
      uint8_t expected = kBloomUnchecked;
      if (!bloom_states_[g].compare_exchange_strong(expected, kBloomKeep, std::memory_order_release)) continue;
      return std::nullopt;
    }
    {
      std::lock_guard lock(bloom_claim_mutex_);
      if (!BloomPays()) {
        uint8_t exp = kBloomUnchecked;
        if (!bloom_states_[g].compare_exchange_strong(exp, kBloomKeep, std::memory_order_release)) continue;
        return std::nullopt;
      }
      const bool proven = bloom_paid_.load(std::memory_order_relaxed) > 0;
      if (!proven && bloom_probing_.load(std::memory_order_acquire)) {
        context.stays = Context::Stays::BloomWait;
        return ScanResult{ScanStatus::Waiting, {}, 0};
      }
      uint8_t expected = kBloomUnchecked;
      if (!bloom_states_[g].compare_exchange_strong(expected, kBloomLoading, std::memory_order_acq_rel)) continue;
      context.bloom_is_probe = !proven;
      if (!proven) bloom_probing_.store(true, std::memory_order_release);
      context.bloom_claimed[0] = g;
      context.bloom_claimed_count = 1;
      // Claim nearby contiguous groups in the same file (backward and forward) so concurrent workers coalesce into one read.
      if (batch_lo < batch_hi) {
        constexpr int64_t kBloomGap = 64 << 10, kMaxBatch = 2 << 20;
        constexpr size_t kMaxNeighborSteps = 64;
        const bool slow = times_ && times_->AreLong();
        const int64_t rt_target = slow ? HostReadAhead().cheap.load(std::memory_order_relaxed) / 2 : 0;
        const auto can_claim_more = [&]() {
          if (proven) return context.bloom_claimed_count < (caller_may_stop_ ? 8u : 64u);
          return context.bloom_claimed_count < 8u || (slow && claimed_avoidable < rt_target && context.bloom_claimed_count < 16u);
        };
        // Returns false when `gg` has a valid sized filter that already lies beyond kBloomGap/kMaxBatch.
        auto try_claim = [&](size_t gg) -> bool {
          const auto& rg = plan_.metadata.groups[gg];
          if (bloom_states_[gg].load(std::memory_order_relaxed) != kBloomUnchecked) return true;
          int64_t next_lo = batch_lo, next_hi = batch_hi, rg_avoidable = 0;
          bool joins = false, too_far = false;
          for (const auto& clause : bloom_clauses_) {
            const size_t c = selected_[clause.slot];
            if (rg.MadeUp(c)) continue;
            const auto& source = layout.columns->source(c);
            if (source.leaves.size() != 1 || !HasInDomainCandidate(clause, source.leaves.front().bloom_type)) continue;
            const auto desc = rg.Bloom(c);
            if (!desc.valid(layout.footer_start) || !desc.has_length) continue;
            if (cache && cache->Find(rg.index, source.leaves.front().slot)) continue;
            const auto chunk = rg.Column(c);
            const int64_t chunk_len = std::min<int64_t>(chunk.length, layout.footer_start);
            if (chunk_len <= 0 || static_cast<int64_t>(desc.length) * 2 > chunk_len) continue;
            if (SkipsRejectedPages(clause.slot) && chunk.full_dictionary && chunk.dictionary_bytes > 0 &&
                desc.length >= chunk.dictionary_bytes) continue;
            const auto end = desc.offset + desc.length;
            const int64_t lo = std::min(next_lo, desc.offset), hi = std::max(next_hi, end);
            const int64_t gap = desc.offset > next_hi ? desc.offset - next_hi : (end < next_lo ? next_lo - end : 0);
            if (gap <= kBloomGap && hi - lo <= kMaxBatch) {
              next_lo = lo;
              next_hi = hi;
              rg_avoidable = std::max(rg_avoidable, chunk_len);
              joins = true;
            } else {
              too_far = true;
            }
          }
          if (!joins) return !too_far;
          if (!MayMatch(layout, rg, selected_, predicates_)) return true;
          uint8_t exp = kBloomUnchecked;
          if (bloom_states_[gg].compare_exchange_strong(exp, kBloomLoading, std::memory_order_acq_rel)) {
            context.bloom_claimed[context.bloom_claimed_count++] = gg;
            batch_lo = next_lo;
            batch_hi = next_hi;
            claimed_avoidable = sat_add(claimed_avoidable, rg_avoidable);
          }
          return true;
        };
        for (size_t gg = g, steps = 0; gg > 0 && steps < kMaxNeighborSteps && can_claim_more(); --gg, ++steps) {
          if (plan_.metadata.groups[gg - 1].file_index != group.file_index) break;
          if (!try_claim(gg - 1)) break;
        }
        for (size_t gg = g + 1, steps = 0; gg < plan_.metadata.groups.size() && steps < kMaxNeighborSteps && can_claim_more(); ++gg, ++steps) {
          if (plan_.metadata.groups[gg].file_index != group.file_index) break;
          if (!try_claim(gg)) break;
        }
      }
    }
    try {
      UseFile(context, group, layout);
      context.stays = Context::Stays::Bloom;
      StartStorageRead(query, index, context, [this, &query, &context, &group] { ReadBloomFilters(query, context, group); });
    } catch (...) {
      bloom_states_[g].store(kBloomKeep, std::memory_order_release);
      for (uint8_t i = 1; i < context.bloom_claimed_count; ++i)
        bloom_states_[context.bloom_claimed[i]].store(kBloomUnchecked, std::memory_order_release);
      context.bloom_claimed_count = 0;
      if (context.bloom_is_probe) {
        bloom_probing_.store(false, std::memory_order_release);
        context.bloom_is_probe = false;
      }
      query.Wake();
      throw;
    }
    return ScanResult{ScanStatus::Waiting, {}, 0};
  }
}

void State::ReadBloomFilters(QueryState& query, Context& context, const RowGroup& group) {
  const uint8_t claimed_count = context.bloom_claimed_count;
  const bool is_probe = context.bloom_is_probe;
  context.bloom_is_probe = false;
  std::array<uint8_t, 65> final_states{};  // 0 = undecided.
  struct Guard {
    std::atomic<uint8_t>* states;
    const std::array<size_t, 65>& claimed;
    uint8_t count;
    const std::array<uint8_t, 65>& final_states;
    std::atomic<bool>& probing;
    bool is_probe;
    QueryState& query;
    ~Guard() {
      for (uint8_t i = 0; i < count; ++i) {
        const uint8_t st = final_states[i] ? final_states[i] : (i == 0 ? kBloomKeep : kBloomUnchecked);
        states[claimed[i]].store(st, std::memory_order_release);
      }
      if (is_probe) probing.store(false, std::memory_order_release);
      query.Wake();
    }
  } guard{bloom_states_.get(), context.bloom_claimed, claimed_count, final_states, bloom_probing_, is_probe, query};

  if (query.IsTerminal() || PastEnd(context)) return;
  context.OpenForRead();
  context.unverified = true;
  const auto& layout = plan_.Layout(group);
  auto* cache = layout.columns->bloom_cache();
  const bool slow = context.host && times_ && times_->AreLong();
  const int64_t rt_bytes = slow ? HostReadAhead().cheap.load(std::memory_order_relaxed) / 4 : 0;
  auto sat_add = [](int64_t a, int64_t b) noexcept { return b > INT64_MAX - a ? INT64_MAX : a + b; };

  struct Item {
    uint8_t claim_idx;
    size_t global_group, group_index, column, leaf_slot, clause_slot;
    BloomDescriptor desc;
    int64_t chunk_length;
    int64_t dict_bytes;
    bool full_dictionary;
  };
  std::vector<Item> sized;
  std::vector<Item> unsized;
  for (uint8_t idx = 0; idx < claimed_count; ++idx) {
    const size_t gg = context.bloom_claimed[idx];
    const auto& rg = plan_.metadata.groups[gg];
    for (size_t ci = 0; ci < bloom_clauses_.size(); ++ci) {
      const auto& clause = bloom_clauses_[ci];
      const size_t c = selected_[clause.slot];
      if (rg.MadeUp(c)) continue;
      const auto& source = layout.columns->source(c);
      if (source.leaves.size() != 1) continue;
      const auto& leaf = source.leaves.front();
      if (!HasInDomainCandidate(clause, leaf.bloom_type)) continue;
      const auto desc = rg.Bloom(c);
      if (!desc.valid(layout.footer_start)) continue;
      if (cache && cache->Find(rg.index, leaf.slot)) continue;
      const auto chunk = rg.Column(c);
      const int64_t chunk_len = std::min<int64_t>(chunk.length, layout.footer_start);
      if (chunk_len <= 0) continue;
      if (SkipsRejectedPages(clause.slot) && chunk.full_dictionary && chunk.dictionary_bytes > 0) {
        if (desc.has_length && desc.length >= chunk.dictionary_bytes) continue;
        if (!desc.has_length && static_cast<int64_t>(kBloomHeaderProbeBytes) >= chunk.dictionary_bytes) continue;
      }
      // Deduplicate by (global_group, column) when multiple clauses reference the same column.
      auto already = [&](const std::vector<Item>& list) {
        return std::ranges::any_of(list, [&](const Item& it) { return it.global_group == gg && it.column == c; });
      };
      if (desc.has_length) {
        if (static_cast<int64_t>(desc.length) * 2 > chunk_len || already(sized)) continue;
        sized.push_back({idx, gg, rg.index, c, leaf.slot, clause.slot, desc, chunk_len, chunk.dictionary_bytes, chunk.full_dictionary});
      } else if (idx == 0) {
        if (static_cast<int64_t>(kBloomHeaderProbeBytes) * 2 > chunk_len || already(unsized)) continue;
        unsized.push_back({idx, gg, rg.index, c, leaf.slot, clause.slot, desc, chunk_len, chunk.dictionary_bytes, chunk.full_dictionary});
      }
    }
  }

  std::array<bool, 65> pruned_group{};
  std::array<bool, 65> has_uncovered{};
  std::array<bool, 65> touched{};

  // Probes all clauses targeting item.column directly from the budgeted read buffer, and caches if within limits.
  auto probe_and_cache = [&](const Item& item, std::span<const std::byte> bitset_bytes) {
    touched[item.claim_idx] = true;
    if (cache) cache->Put(item.group_index, item.leaf_slot, bitset_bytes);
    const std::span<const uint8_t> bitset(reinterpret_cast<const uint8_t*>(bitset_bytes.data()), bitset_bytes.size());
    const auto bt = layout.columns->source(item.column).leaves.front().bloom_type;
    for (const auto& clause : bloom_clauses_) {
      if (selected_[clause.slot] != item.column || !HasInDomainCandidate(clause, bt)) continue;
      if (!ClauseMayMatchBloom(clause, layout, item.column, bitset)) {
        pruned_group[item.claim_idx] = true;
        break;
      }
    }
  };
  auto store_item = [&](const Item& item, std::span<const std::byte> slice) {
    touched[item.claim_idx] = true;
    const auto hdr = ParseBloomHeader(slice);
    if (!hdr || static_cast<int64_t>(hdr->header_bytes) + static_cast<int64_t>(hdr->num_bytes) != item.desc.length) {
      if (cache) cache->PutUnusable(item.group_index, item.leaf_slot);
      return;
    }
    probe_and_cache(item, slice.subspan(hdr->header_bytes, hdr->num_bytes));
  };

  if (!sized.empty()) {
    std::vector<FileRange> wanted;
    wanted.reserve(sized.size());
    int64_t max_item = 0;
    for (const auto& item : sized) {
      wanted.push_back({item.desc.offset, item.desc.offset + item.desc.length});
      max_item = std::max<int64_t>(max_item, item.desc.length);
    }
    constexpr int64_t kBloomGap = 64 << 10, kMaxBatch = 2 << 20;
    const int64_t max_req = std::max<int64_t>(kMaxBatch, max_item);
    auto requests = PlanRequests(std::move(wanted), slow ? kBloomGap : 0, kBloomGap, max_req);
    const int64_t room = static_cast<int64_t>(std::min<uint64_t>(budget_->state()->Room(), static_cast<uint64_t>(INT64_MAX)));
    const int64_t batch_cap = std::max<int64_t>(max_req, room / 4);
    int64_t total_read = 0;
    for (const auto& req : requests) {
      if (query.IsTerminal() || PastEnd(context)) return;
      bool has_current = false;
      int64_t batch_avoidable = 0;
      std::vector<size_t> covered;
      for (size_t i = 0; i < sized.size(); ++i) {
        const auto& item = sized[i];
        if (item.desc.offset < req.begin || item.desc.offset + item.desc.length > req.end) continue;
        has_current |= item.claim_idx == 0;
        covered.push_back(i);
      }
      if (!has_current) {
        for (const size_t i : covered) has_uncovered[sized[i].claim_idx] = true;
        continue;
      }
      for (const size_t i : covered) batch_avoidable = sat_add(batch_avoidable, sized[i].chunk_length);
      const bool gap_too_big = req.size() * 2 > batch_avoidable;
      const bool rtt_too_big = req.size() + rt_bytes > batch_avoidable;
      const bool over_cap = total_read && total_read + req.size() > batch_cap;
      if (gap_too_big || rtt_too_big || over_cap) {
        if (covered.size() > 1 && gap_too_big) {
          // Wasted gap bytes in a coalesced span made the batch fail the 2x gate; fall back to group 0's own filters.
          for (const size_t i : covered) {
            const auto& item = sized[i];
            if (item.claim_idx != 0) { has_uncovered[item.claim_idx] = true; continue; }
            if (static_cast<int64_t>(item.desc.length) + rt_bytes > item.chunk_length ||
                (total_read && total_read + item.desc.length > batch_cap)) {
              touched[0] = true;
              continue;
            }
            MutableBuffer buf;
            try {
              buf = MutableBuffer::Allocate(budget_, static_cast<size_t>(item.desc.length));
            } catch (const EngineError& e) {
              if (e.code() == ErrorCode::ResourceLimit) { touched[0] = true; continue; }
              throw;
            }
            total_read += item.desc.length;
            context.file->Read(item.desc.offset, {buf.data(), buf.size()});
            store_item(item, {buf.data(), buf.size()});
          }
        } else {
          for (const size_t i : covered) touched[sized[i].claim_idx] = true;
        }
        continue;
      }
      MutableBuffer buffer;
      try {
        buffer = MutableBuffer::Allocate(budget_, static_cast<size_t>(req.size()));
      } catch (const EngineError& e) {
        if (e.code() == ErrorCode::ResourceLimit) {
          for (const size_t i : covered) touched[sized[i].claim_idx] = true;
          continue;
        }
        throw;
      }
      total_read += req.size();
      context.file->Read(req.begin, {buffer.data(), buffer.size()});
      for (const size_t i : covered) {
        const auto& item = sized[i];
        store_item(item, {buffer.data() + (item.desc.offset - req.begin), static_cast<size_t>(item.desc.length)});
      }
    }
  }

  for (const auto& item : unsized) {
    if (query.IsTerminal() || PastEnd(context)) return;
    if (slow && rt_bytes * 2 > item.chunk_length) continue;
    const size_t probe_len = static_cast<size_t>(std::min<int64_t>(kBloomHeaderProbeBytes, layout.footer_start - item.desc.offset));
    std::array<std::byte, kBloomHeaderProbeBytes> prefix{};
    context.file->Read(item.desc.offset, std::span(prefix).first(probe_len));
    const auto hdr = ParseBloomHeader(std::span(prefix).first(probe_len));
    if (!hdr) {
      if (cache) cache->PutUnusable(item.group_index, item.leaf_slot);
      continue;
    }
    const int64_t total = static_cast<int64_t>(hdr->header_bytes) + static_cast<int64_t>(hdr->num_bytes);
    if (total > layout.footer_start - item.desc.offset || total > kMaxBloomBytes) {
      if (cache) cache->PutUnusable(item.group_index, item.leaf_slot);
      continue;
    }
    if (SkipsRejectedPages(item.clause_slot) && item.full_dictionary && item.dict_bytes > 0 && total >= item.dict_bytes) continue;
    if (total * 2 > item.chunk_length) continue;
    if (static_cast<uint64_t>(total) <= probe_len) {
      probe_and_cache(item, std::span(prefix).subspan(hdr->header_bytes, hdr->num_bytes));
      continue;
    }
    if (slow && total + rt_bytes * 2 > item.chunk_length) continue;
    MutableBuffer buffer;
    try {
      buffer = MutableBuffer::Allocate(budget_, hdr->num_bytes);
    } catch (const EngineError& e) {
      if (e.code() == ErrorCode::ResourceLimit) continue;
      throw;
    }
    const size_t have = probe_len > hdr->header_bytes ? probe_len - hdr->header_bytes : 0;
    if (have) std::memcpy(buffer.data(), prefix.data() + hdr->header_bytes, have);
    const size_t need = hdr->num_bytes - have;
    if (need) context.file->Read(item.desc.offset + static_cast<int64_t>(hdr->header_bytes + have),
                                 std::span(buffer.data() + have, need));
    probe_and_cache(item, {buffer.data(), hdr->num_bytes});
  }

  uint32_t batch_paid = 0, batch_in_vain = 0;
  for (uint8_t idx = 0; idx < claimed_count; ++idx) {
    if (pruned_group[idx]) {
      final_states[idx] = kBloomPrunedUncounted;
      ++batch_paid;
    } else if (idx == 0 || (touched[idx] && !has_uncovered[idx])) {
      final_states[idx] = kBloomKeep;
      ++batch_in_vain;
    }
  }
  if (batch_paid) bloom_paid_.fetch_add(batch_paid, std::memory_order_relaxed);
  if (batch_in_vain) bloom_in_vain_.fetch_add(batch_in_vain, std::memory_order_relaxed);
}

// Looks into the dictionaries that the bounds of the row group need. If that fails, the reader of the column will say why.
void State::ReadEntries(QueryState& query, Context& context, const RowGroup& group) {
  context.OpenForRead();
  const auto& layout = plan_.Layout(group);
  std::vector<std::pair<size_t, ColumnRange>> chunks;
  std::vector<FileRange> ranges;
  for (size_t i = 0; i < summaries_.size(); ++i) {
    const auto& [c, need] = summaries_[i];
    const auto type = layout.schema.fields[c].type;
    const auto stats = context.stats.Column(c);
    if (!need.extremes || !NeedsEntries(stats, layout.encodings[c], type)) continue;
    chunks.emplace_back(i, stats);
    ranges.push_back({stats.offset, stats.offset + stats.dictionary_bytes});
  }
  try {
    for (const auto& [i, chunk] : chunks) chunk.Validate(group.rows, layout.footer_start);
    if (const auto room = context.host ? WindowBytes(context) : 0) FetchRanges(query, context, ranges, ranges, ranges, room);
    for (const auto& [i, chunk] : chunks) {
      const auto c = summaries_[i].column;
      auto bytes = MutableBuffer::Allocate(budget_, chunk.dictionary_bytes);
      context.file->Read(chunk.offset, {bytes.data(), bytes.size()});
      PageInput input(budget_, chunk.offset, std::move(bytes).Freeze());
      ColumnReader reader(budget_, context.decoder, layout.schema.fields[c].type, layout.Definition(c), group.rows, chunk.codec, layout.encodings[c]);
      context.entries[i] = reader.ReadFloatEntries(input);
    }
  } catch (const EngineError& error) {
    if (error.code() == ErrorCode::Cancelled || (context.host && context.host->failed())) throw;
  }
}

std::pair<Int128, Int128> State::Extremes(Context& context, const FileLayout& layout, size_t summary) const {
  const auto c = summaries_[summary].column;
  const auto type = layout.schema.fields[c].type;
  const auto stats = context.stats.Column(c);
  if (!type.is_floating()) return *ExtremeNumbers(stats, layout.encodings[c], type);
  const auto* entries = summary < context.entries.size() && context.entries[summary] ? &*context.entries[summary] : nullptr;
  return *ExtremeFloats(stats, layout.encodings[c], type, entries);
}

Buffer State::StandIn(Context& context, const FileLayout& layout, size_t column) const {
  for (size_t s = 0; s < summaries_.size(); ++s) {
    if (summaries_[s].column != column || !context.tellable[s]) continue;
    const auto value = Extremes(context, layout, s).first;
    const auto rows = static_cast<size_t>(std::min<int64_t>(context.end - context.begin, 32768));
    try {
      const auto fill = [&]<class Word>(Word) {
        auto values = MutableBuffer::Allocate(budget_, rows * sizeof(Word));
        std::ranges::fill(std::span(reinterpret_cast<Word*>(values.data()), rows), static_cast<Word>(value));
        return std::move(values).Freeze();
      };
      const auto bytes = layout.encodings[column].bytes;
      return bytes <= 4 ? fill(int32_t{}) : bytes <= 8 ? fill(int64_t{}) : fill(Int128{});
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
    }
  }
  return {};
}

bool State::Summarize(Context& context, bool all) const {
  auto& [extremes, present] = context.summary;
  const auto& group = plan_.metadata.groups[context.group];
  const auto& layout = plan_.Layout(group);
  try {
    for (size_t s = 0; s < summaries_.size(); ++s) {
      const auto& [c, need] = summaries_[s];
      const auto type = layout.schema.fields[c].type;
      const auto stats = context.stats.Column(c);
      const bool none = !need.extremes || stats.null_count == group.rows || !(all || context.tellable[s]);
      // Each part of a split row group says the same of the bounds, and counts its own rows. So another part may still be read.
      const auto nulls = std::max<int64_t>(stats.null_count, 0);
      present.push_back(static_cast<uint64_t>(!all || nulls == group.rows ? 0 : context.end - context.begin - (context.split ? 0 : nulls)));
      if (type.has_byte_offsets()) {
        const auto strings = none ? std::nullopt : ExtremeStrings(stats, type);
        extremes.push_back(MakeStrings(budget_, 2, type.offset_width(), [&](size_t i) -> StringValue {
          if (!strings) return std::nullopt;
          return i ? strings->second : strings->first;
        }));
        continue;
      }
      const size_t width = ValueBitWidth(type) <= 8 ? 1 : ValueBitWidth(type) / 8;
      auto values = MutableBuffer::Allocate(budget_, 2 * width);
      std::memset(values.data(), 0, values.size());
      if (none) {
        auto validity = MutableBuffer::Allocate(budget_, 1);
        validity.data()[0] = {};
        extremes.emplace_back(std::move(values).Freeze(), std::move(validity).Freeze());
        continue;
      }
      const auto numbers = Extremes(context, layout, s);
      const auto store = [&]<class T>(T) {
        const T pair[]{static_cast<T>(numbers.first), static_cast<T>(numbers.second)};
        std::memcpy(values.data(), pair, sizeof(pair));
      };
      if (width == 1) store(int8_t{});
      else if (width == 2) store(int16_t{});
      else if (width == 4) store(int32_t{});
      else if (width == 8) store(int64_t{});
      else store(Int128{});
      extremes.emplace_back(std::move(values).Freeze());
    }
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
    extremes.clear();
    return false;  // Reading it stays within the budget.
  }
  return true;
}

// The lowest rank a row of this group can have, zero if its statistics cannot
// tell, or nothing if every row is a null that sorts after all values.
std::optional<uint64_t> State::BestRank(const RowGroup& group) const {
  const auto& stats = group.Column(cutoff_->column);
  if (cutoff_->nulls_first) {
    if (stats.null_count != 0) return 0;
  } else if (stats.null_count == group.rows) {
    return {};
  }
  const auto encoding = plan_.Layout(group).encodings[cutoff_->column];
  if (!encoding.bytes || encoding.bytes > 8) return 0;
  const auto bounds = IntegerBounds(stats, encoding, cutoff_->type);
  if (!bounds) return 0;
  auto rank = [&](int64_t bound) {
    return cutoff_->Rank(cutoff_->type == Type::UInt64 ? Int128{static_cast<uint64_t>(bound)} :
                         cutoff_->type == Type::UInt32 ? Int128{static_cast<uint32_t>(bound)} : Int128{bound});
  };
  // Signed bounds of an unsigned column can cross once they are reinterpreted.
  const auto low = rank(bounds->first), high = rank(bounds->second);
  if (cutoff_->descending ? high > low : low > high) return 0;
  return cutoff_->descending ? high : low;
}

// The best text key that a row group can have, if its statistics tell. A
// truncated bound only makes the group look better than it is.
std::optional<std::string_view> BestText(const ColumnRange& stats, bool descending) {
  if (!stats.lower || !stats.upper || *stats.lower > *stats.upper) return {};
  return descending ? *stats.upper : *stats.lower;
}

// Start with the row groups that can hold the best keys. Nulls that sort first
// win against every string, and a group of nulls that sort last wins against
// none. A group without statistics has to be read in any case.
void State::OrderByText() {
  struct Group { int place; std::string_view best; uint32_t index; };
  std::pmr::vector<Group> ranked(&resource_);
  const auto& groups = plan_.metadata.groups;
  ranked.reserve(groups.size());
  for (size_t g = 0; g < groups.size(); ++g) {
    const auto& stats = groups[g].Column(text_cutoff_->column);
    const auto best = BestText(stats, text_cutoff_->descending);
    const int place = text_cutoff_->nulls_first && stats.null_count != 0 ? 0 :
                      stats.null_count == groups[g].rows ? 3 : best ? 1 : 2;
    ranked.push_back({place, place == 1 ? *best : std::string_view{}, static_cast<uint32_t>(g)});
  }
  std::ranges::sort(ranked, [&](const Group& a, const Group& b) {
    if (a.place != b.place) return a.place < b.place;
    if (const auto order = a.best.compare(b.best)) return text_cutoff_->descending ? order > 0 : order < 0;
    return a.index < b.index;
  });
  order_.reserve(groups.size());
  for (const auto& group : ranked) order_.push_back(group.index);
}

// Whether no row from here to the end of the group can win.
bool State::Excluded(Context& context) const {
  if (text_cutoff_) {
    text_cutoff_->Refresh(context.cutoff);
    if (!context.cutoff.active()) return false;
    const auto& group = plan_.metadata.groups[context.group];
    const auto& stats = group.Column(text_cutoff_->column);
    if (text_cutoff_->nulls_first && stats.null_count != 0) return false;
    if (stats.null_count == group.rows) return true;
    const auto best = BestText(stats, text_cutoff_->descending);
    return best && text_cutoff_->ExcludesText(context.cutoff, *best, group.ordinal + context.row);
  }
  cutoff_->Refresh(context.cutoff);
  if (!context.cutoff.active()) return false;
  const auto& group = plan_.metadata.groups[context.group];
  // A null that sorts first beats every rank, including the best one.
  if (cutoff_->nulls_first && group.Column(cutoff_->column).null_count != 0) return false;
  const auto best = BestRank(group);
  return !best || TopKCutoff::Bound{*best, group.ordinal + context.row} > context.cutoff.bound;
}

// The first row to see from the current one on, or the end of the range that the context reads.
int64_t State::NextVisible(Context& context) const {
  const auto ordinal = plan_.metadata.groups[context.group].ordinal;
  return std::min<uint64_t>(hidden_->NextVisible(context.hidden_at, ordinal + context.row) - ordinal, context.end);
}

// The rows to see among `count` rows of a slice, of which some are hidden.
std::span<const uint32_t> State::SelectVisible(Context& context, uint64_t first, uint32_t count) const {
  auto& rows = context.position_matches;
  if (rows.size() < count) rows.resize(count);
  return std::span(rows).first(hidden_->Visible(context.hidden_at, first, count, rows.data()));
}

// A slice of text in which hidden rows are empty. A few entries of a dictionary can stand for more text
// than a column can hold, and a hidden row must not be what makes a query fail.
Column State::ReadVisibleText(Context& context, size_t slot, uint64_t first, uint32_t count) {
  auto& reader = context.columns[slot].reader;
  return reader.ReadSpread(count, SelectVisible(context, first, count), context.levels, context.indices);
}

// Mark the rows of a new key batch that can still win.
void State::SelectCandidates(Context& context, uint32_t count, ScanWork& work) {
  ProfileScope filter(work.filter_profile);
  const auto& key = context.key;
  const unsigned width = cutoff_->type.id() == TypeId::Decimal128 ? key.value_width : ValueBitWidth(cutoff_->type) / 8;
  const auto range = cutoff_->Range(context.cutoff, key, width,
                                    plan_.metadata.groups[context.group].ordinal + context.row);
  const auto* validity = key.validity.size() ? reinterpret_cast<const uint8_t*>(key.validity.data()) : nullptr;
  context.candidates.resize((count + 63) / 64);
  uint32_t kept = 0;
  for (uint32_t row = 0; row < count; row += 64) {
    const auto lanes = std::min(64u, count - row);
    const auto all = UINT64_MAX >> (64 - lanes);
    // A decimal stored in sixteen bytes has no lane to compare.
    auto word = width ? range.Mask(row, lanes) : all;
    if (cutoff_->nulls_first && validity) word |= all & ~ValidityMask(validity, key.offset + row, lanes);
    context.candidates[row / 64] = word;
    kept += std::popcount(word);
  }
  context.key_rows = count;
  context.key_begin = 0;
  // Reading the key first pays when it spares the other columns some rows.
  // If most rows remain, filter a growing number of batches before retrying.
  if (kept > count / 2) context.key_pause = context.key_backoff = std::min(context.key_backoff * 2, 64u);
  else context.key_backoff = 1;
}

ScanResult State::Next(QueryState& query, std::size_t index, uint64_t max_rows,
                       ScanWork& work) {
  if (index >= contexts_.size()) return {ScanStatus::Finished, {}, 0};
  if (IsReading(index)) return {ScanStatus::Waiting, {}, 0};
  const bool new_range = !contexts_[index].active || contexts_[index].row == contexts_[index].end;
  auto result = ReadNext(query, index, max_rows, work);
  // The file may have been written to since it was opened. Every page behind this
  // result has been read, so it is good if the file still has its old content.
  // While it waits, an I/O thread owns the context.
  if (result.status == ScanStatus::Waiting || result.status == ScanStatus::Yield) {
    result.first_in_group = new_range;
    return result;
  }
  auto& context = contexts_[index];
  if (context.starting) {
    counts_->passing.fetch_add(context.needs.passing, std::memory_order_seq_cst);
    counts_->starting.fetch_sub(std::exchange(context.starting, 0), std::memory_order_seq_cst);
  }
  // Somebody else in the query may have given memory back.
  if (counts_->resting.load(std::memory_order_relaxed)) NoteRoom(query);
  if (std::exchange(context.unverified, false) && !context.file->SameContent()) FileChanged(context.file->path());
  if (result.status != ScanStatus::Finished) CheckUnopened(context);
  if (plan_.hidden && work.count_hidden) result.hidden = plan_.hidden->Count(result.ordinal, result.ordinal + result.rows);
  return result;
}

// Each active context holds at most one partition. Pruned groups
// and metadata-only projections need no page reads.
void State::UseFile(Context& context, const RowGroup& group, const FileLayout& layout) {
  if (!plan_.file && !selected_.empty() && context.layout != &layout) {
    context.opened.reset();
    context.vectored = nullptr;
    context.partition = plan_.bound->parts[group.file_index].get();
    context.SetFile(context.partition->file.get(), cancel_.token());
  }
  context.layout = &layout;
}

ScanResult State::ReadNext(QueryState& query, std::size_t index, uint64_t max_rows,
                           ScanWork& work) {
  auto& context = contexts_[index];
  if (context.advance) {
    for (auto& column : context.filters) column.offset += context.advance;
    context.key_values.offset += context.advance;
    context.advance = 0;
  }
  if (!context.filter_rows) {
    context.filters.clear();
    context.key_values = {};
  }
  context.output.clear();
  context.unread = false;
  if (context.active && context.row == context.end) {
    if (late_search_) {
      // No later survivor will advance this partially consumed filter page.
      auto& reader = context.columns[EarlyColumns()].reader;
      while (reader.PageRowsLeft()) {
        reader.SkipFilterRows(reader.BatchSize(), context.levels, context.indices);
        if (query.ShouldYield()) return {ScanStatus::Yield, {}, 0};
      }
    }
    if (auto* op = work.scan_profile) {
      size_t unread = 0;
      for (const auto& column : context.columns) unread += column.input.indexed_pages_left(context.begin);
      if (unread) {
        ProfileSlot::Add(op->op.pages_total, unread);
        ProfileSlot::Add(op->op.pages_pruned, unread);
      }
      uint64_t rows = context.row - context.begin;
      if (plan_.hidden) {
        const auto first = plan_.metadata.groups[context.group].ordinal + context.begin;
        rows -= plan_.hidden->Count(first, first + rows);
      }
      op->owner.Span(context.split ? "ParquetScan.RowRange" : "ParquetScan.RowGroup", op->op.id,
                     context.profile_start, op->owner.Now(), 0, rows, 0);
    }
    context.needed_all.clear();
    for (const auto& column : context.columns) context.needed_all.push_back(column.input.NeededAll());
    context.columns.clear();
    if (context.windows) context.windows->Clear();
    if (!context.located) context.selection.reset();
    context.active = false;
  }
  if (!context.active && context.stays == Context::Stays::No) {
    if (IsSurplus(query, index)) {
      // From here on it neither reads nor waits for room. Those that do must not count on it.
      if (std::exchange(context.rests, std::nullopt)) counts_->resting.fetch_sub(1, std::memory_order_seq_cst);
      NoteRoom(query, EndRead(context));
      return {ScanStatus::Waiting, {}, 0};
    }
    do {
      std::optional<Part> part;
      do {
        // Parts that are read ahead cost more work, which pays only on threads that would idle otherwise. The same
        // holds for parts of few rows with many bytes. And if the page index rules out nearly all rows, most of the work is
        // to read that index, which each part does again.
        const bool few_left = rows_left_.load(std::memory_order_relaxed) < indexed_rows_.load(std::memory_order_relaxed) / 16;
        part = MayRead(context, few_left || query.OthersWork());
        if (!part) return {ScanStatus::Waiting, {}, 0};
      } while (part->range && !Claim(context, *part));
      if (!part->range) {
        EndRead(context);
        // A limit that the rows of the scan satisfy does not need the files behind them.
        const auto& groups = plan_.metadata.groups;
        if (groups.empty() || end_row_ > groups.back().ordinal + groups.back().rows) CheckEmpty();
      }
      NoteRoom(query);
      if (host_reads_) {
        allowed_.store(Readers(query), std::memory_order_relaxed);
        if (part->range && caller_may_stop_) query.BeginsPart();
        if (part->range && !NextPart(false).range) query.Wake();  // Those that are too many can finish now.
      }
      if (!part->range) {
        if (!std::exchange(context.ended, true)) {
          context.LetGo(budget_);
          // All contexts have the same of these. Whoever has ended does not look at them any more.
          if (ended_.fetch_add(1, std::memory_order_acq_rel) + 1 == contexts_.size()) settled_.clear();
        }
        return {ScanStatus::Finished, {}, 0};
      }
    } while (!context.end);
    if (context.located && (context.located != context.group || !context.split)) {
      context.located.reset();
      context.selection.reset();
    }
    context.entries.clear();
  }
  if (!context.active) {
    const auto stays = std::exchange(context.stays, Context::Stays::No);
    const auto& group = plan_.metadata.groups[context.group];
    const auto& layout = plan_.Layout(group);
    const bool from_bloom = stays == Context::Stays::Bloom || stays == Context::Stays::BloomWait;
    bool told = false;
    if (from_bloom) {
      context.row = context.begin;
      if (PastEnd(context))
        return {ScanStatus::Skipped, {}, static_cast<uint64_t>(context.end - context.begin), group.ordinal + context.begin};
      if (auto bloom = CheckBloom(query, index, context, group, layout)) return *bloom;
      if (hidden_) context.hidden_at = hidden_->From(group.ordinal + context.begin);
      context.hidden_until = 0;
      if ((cutoff_ || text_cutoff_) && Excluded(context)) {
        if (auto* op = ProfileScope::Current(); op && !context.split) ProfileSlot::Add(op->op.row_groups_pruned, 1);
        return {ScanStatus::Skipped, {}, static_cast<uint64_t>(context.end - context.begin), group.ordinal + context.begin};
      }
    } else {
      // The query is done with those of the last row group. Reading pages may need their memory.
      context.summary.extremes.clear();
      context.summary.present.clear();
      // Whether all rows pass takes as long to find out as whether any can. So ask that first: many row groups can
      // be ruled out, and few of them cost more than these tests.
      context.stats.Begin(group);
      const bool excluded = summarizes_ && !MayMatch(layout, group, selected_, predicates_, &context.stats);
      const auto known = excluded ? Known::No : HasSummary(group, context.stats, &context);
      if (known == Known::WithEntries) {
        UseFile(context, group, layout);
        context.entries.resize(summaries_.size());
        context.stays = Context::Stays::Looked;
        StartStorageRead(query, index, context, [this, &query, &context, &group] { ReadEntries(query, context, group); });
        return {ScanStatus::Waiting, {}, 0};
      }
      const bool summarized = known == Known::Yes && Summarize(context, true);
      if (stays == Context::Stays::Looked) {
        bool paid = summarized;
        for (size_t i = 0; i < summaries_.size(); ++i) paid = paid || (context.entries[i] && context.tellable[i]);
        (paid ? looks_paid_ : looks_in_vain_).fetch_add(1, std::memory_order_relaxed);
      }
      told = stays == Context::Stays::Told;
      if (known == Known::Some && !told && Summarize(context, false)) {
        context.stays = Context::Stays::Told;
        ScanResult first{ScanStatus::Skipped, {}, 0, group.ordinal + context.begin};
        first.summary = &context.summary;
        return first;
      }
      if (summarized) {
        if (auto* op = ProfileScope::Current(); op && !context.begin) ProfileSlot::Add(op->op.row_groups_pruned, 1);
        ScanResult skipped{ScanStatus::Skipped, {}, static_cast<uint64_t>(context.end - context.begin), group.ordinal + context.begin};
        skipped.summary = &context.summary;
        return skipped;
      }
      if (auto* op = ProfileScope::Current()) context.profile_start = op->owner.Now();
      if (plan_.positions) {
        const auto here = PositionsIn(group, context.begin, context.end);
        if (here.empty()) {
          if (auto* op = ProfileScope::Current(); op && !context.split) ProfileSlot::Add(op->op.row_groups_pruned, 1);
          return {ScanStatus::Skipped, {}, static_cast<uint64_t>(context.end - context.begin), group.ordinal + context.begin};
        }
        context.pos_index = static_cast<size_t>(here.data() - plan_.positions->data());
        context.pos_end = context.pos_index + here.size();
        const uint64_t begin = group.ordinal + context.begin, end = group.ordinal + context.end;
        context.dense_positions = here.size() >= 16 && here.size() * uint64_t{4096} > end - begin &&
            here.front() - begin < 4096 && end - 1 - here.back() < 4096;
      } else {
        context.dense_positions = false;
      }
      if (excluded || (!summarizes_ && !MayMatch(layout, group, selected_, predicates_))) {
        if (auto* op = ProfileScope::Current()) ProfileSlot::Add(op->op.row_groups_pruned, 1);
        return {ScanStatus::Skipped, {}, static_cast<uint64_t>(group.rows), group.ordinal};
      }
      if (!MatchesKeys(layout, group, selected_, work.runtime_filters) || !MayMatch(layout, group, selected_, hints_)) {
        if (auto* op = ProfileScope::Current()) {
          const auto rows = plan_.VisibleRows(group, context.begin, context.end);
          if (!context.split) ProfileSlot::Add(op->op.row_groups_pruned, 1);
          ProfileSlot::Add(op->op.runtime_filter_rows_in, rows);
          ProfileSlot::Add(op->op.runtime_filter_rows_pruned, rows);
        }
        return {ScanStatus::Skipped, {}, static_cast<uint64_t>(context.end - context.begin), group.ordinal + context.begin};
      }
      context.row = context.begin;
      if (hidden_) context.hidden_at = hidden_->From(group.ordinal + context.begin);
      context.hidden_until = 0;
      if ((hidden_ && NextVisible(context) == context.end) || ((cutoff_ || text_cutoff_) && Excluded(context))) {
        if (auto* op = ProfileScope::Current(); op && !context.split) ProfileSlot::Add(op->op.row_groups_pruned, 1);
        return {ScanStatus::Skipped, {}, static_cast<uint64_t>(context.end - context.begin), group.ordinal + context.begin};
      }
      if (!told && !bloom_clauses_.empty())
        if (auto bloom = CheckBloom(query, index, context, group, layout)) return *bloom;
    }
    UseFile(context, group, layout);
    context.observe_keys = plan_.coverage != nullptr;
    context.checked_payload_index = nested_selected_ || !group.indexed || context.dense_positions;
    context.slice = 0;
    context.row = context.search_row = context.payload_row = context.begin;
    context.key_row = context.filter_row = context.begin;
    context.first = Context::First::Undecided;
    context.key_rows = 0;
    context.key_ready = false;
    PlanEntryFilters(context);
#if defined(__APPLE__)
    context.group_bytes = 0;
    context.initial_prepare = true;
    context.range_read = false;
#endif
    context.columns.clear();
    if (context.windows) context.windows->Clear();
    context.columns.reserve(selected_.size());
    context.needed_all.reserve(selected_.size());
    context.chunks.clear();
    context.chunks.reserve(selected_.size());
    // Read small eager chunks in one pass when the grant has ample room.
    // Deferred payloads and indexed pages retain their exact skip boundaries.
    size_t chunk_limit = 0;
    if (!nested_selected_ && !replay_ && !group.indexed && eager_columns_) {
      const auto& state = *budget_->state();
      std::lock_guard lock(state.ledger->mutex);
      const auto share = (state.reservation - state.Used()) / threads_;
      if (share >= (8U << 20))
        chunk_limit = std::min<uint64_t>(512U << 10, share / 8 / eager_columns_);
    }
    GroupStats stats;
    stats.Begin(group);
    for (auto c : selected_) {
      // Without a column to read, a scan of several files opens none of them.
      const auto path = plan_.file ? plan_.file->path() : std::string_view(context.partition->path);
      auto& column = context.chunks.emplace_back(stats.Column(c));
      const auto& field = layout.schema.fields[c];
      if (field.type.is_nested()) {
        const auto& type = plan_.schema().fields[c].type;
        ColumnReader reader(budget_, context.decoder, type, field.nullable, group.rows, Codec::Uncompressed, {});
        reader.SetNestedReader(std::allocate_shared<NestedReader>(std::pmr::polymorphic_allocator<NestedReader>(&resource_),
            budget_, context.decoder, field, type, group.rows, layout.leaves[c], group.Nested(c), layout.footer_start,
            plan_.schema().fields[c].name, path, plan_.hidden.get(), group.ordinal));
        context.columns.push_back({PageInput(budget_, 0, 0), std::move(reader)});
        continue;
      }
      const bool in_file = !group.MadeUp(c);
      if (in_file) column.Validate(group.rows, layout.footer_start);
      const auto* made_up = MadeUp(group, context.columns.size(), column);
      const bool counted = made_up && in_file;
      if (counted) column = made_up->Range(group.index, group.rows);
      if (told) {
        if (auto values = StandIn(context, layout, c); values.size()) {
          ColumnReader reader(budget_, context.decoder, field.type, field.nullable, group.rows, column.codec, layout.encodings[c]);
          reader.SetConstant(std::move(values));
          context.columns.push_back({PageInput(budget_, 0, 0), std::move(reader)});
          continue;
        }
      }
      auto* cache = counted || (plan_.save_pages && !plan_.cached_columns[c]) ? nullptr : pages_;
      if (const auto* values = SettledValues(layout, group, context.columns.size(), stats)) {
        ColumnReader reader(budget_, context.decoder, field.type, field.nullable, group.rows, column.codec, layout.encodings[c]);
        reader.SetConstant(*values);  // The same for each row, so it does not matter where a range begins.
        context.columns.push_back({PageInput(budget_, 0, 0), std::move(reader)});
        continue;
      }
      // Only the first columns to be read are sure to be needed whole.
      const bool early = cutoff_ && context.cutoff.active() && !context.key_pause ? context.columns.size() == KeySlot()
                                                                      : context.columns.size() < EarlyColumns();
      const auto probe = early && uint64_t(column.length) <= chunk_limit
          ? static_cast<uint32_t>(column.length) : PageInput::kLookahead;
      // The pages of a column that the file does not have are only for the rows of this range.
      const auto rows = made_up ? context.end - context.begin : group.rows;
      context.columns.push_back({made_up ? PageInput(budget_, 0, made_up->Pages(budget_, group.index, context.begin, rows))
                                         : PageInput(budget_, column.offset, column.length, probe),
          ColumnReader(budget_, context.decoder, layout.schema.fields[c].type,
              counted ? int16_t{0} : layout.Definition(c),
              rows, column.codec, counted ? made_up->encoding() : layout.encodings[c], cache, cache && plan_.save_pages)});
      context.columns.back().reader.SetSource(plan_.schema().fields[c].name, path);
      if (made_up) {
        context.columns.back().reader.SetMadeUp();
      } else if (context.begin) {
        context.columns.back().reader.StartAt(context.begin);
        context.columns.back().input.PutOffDictionary();
      } else if (context.columns.size() <= context.needed_all.size() && context.needed_all[context.columns.size() - 1]) {
        context.columns.back().input.ExpectAll();
      }
      const auto slot = context.columns.size() - 1;
      // A filter that reads decoded text needs the dictionary's bytes. One the
      // scan runs on encoded values does not.
      const bool decoded_filter = work.filter_plan && slot < eager_columns_ &&
          (HasEntryFilter(slot) || column_terms_.empty() || column_terms_[slot].empty());
      if (OutputsLength(slot) && !decoded_filter) context.columns.back().reader.ProjectLengths();
      if (OutputsCoded(slot)) context.columns.back().reader.AllowCoded(context.end - context.begin, texts_stay_);
      if (work.filter_plan && slot < eager_columns_ && HasEntryFilter(slot)) {
        // During a pause the column reads as text, its own terms included.
        if (!context.entry_pauses[slot].groups) {
          const auto terms = column_terms_.empty() ? std::span<const StringPredicate>{} : column_terms_[slot];
          context.columns.back().reader.SetStringFilter(terms, true, true);
        }
      } else if (work.filter_plan && slot < column_terms_.size() && !column_terms_[slot].empty()) {
        const bool projected = std::ranges::find(output_columns_, slot) != output_columns_.end();
        context.columns.back().reader.SetStringFilter(column_terms_[slot], projected);
      }
      if (work.filter_plan && SkipsRejectedPages(slot))
        // A costly expression must save more on rows than it adds on entries.
        context.columns.back().reader.SkipRejectedPages(
            &dictionary_tests_[slot].plan, dictionary_tests_[slot].simple ? group.rows : group.rows / 16);
    }
    context.active = true;
    context.skips_index = SkipsIndex(context);
    const bool indexed = group.indexed && !context.skips_index;
    const bool use_bounds = !nested_selected_ && indexed &&
        (search_page_bounds_ || !work.runtime_filters.empty() || (!hints_.empty() && !context.host)) && !replay_ && !context.observe_keys &&
        std::ranges::any_of(Bounded(context), [&](size_t slot) {
          if (context.columns[slot].reader.constant()) return false;
          const auto& indexes = group.Indexes(selected_[slot]);
          return indexes.bounds.valid(layout.footer_start) && indexes.offsets.valid(layout.footer_start);
        });
    const bool seek = (context.split || (plan_.positions && !context.dense_positions && !nested_selected_)) &&
        indexed && std::ranges::any_of(selected_, [&](size_t c) {
          return group.Indexes(c).offsets.valid(layout.footer_start);
        });
    const auto marks = context.split ? page_marks_.find(context.group) : page_marks_.end();
    if (marks != page_marks_.end()) {
      context.interval = 0;
      context.checked_payload_index = true;
      const auto find = [this, &query, &context, &group, marks = std::span(marks->second)] {
        context.OpenForRead();
        auto& selection = context.selection.emplace(&resource_);
        try {
          selection.ranges.assign(1, {context.begin, context.end});
          selection.locations.resize(selected_.size());
          const auto parts = marks.size() / selected_.size();
          for (size_t i = 0; i < selected_.size() && !query.IsTerminal(); ++i) {
            const auto& reader = context.columns[i].reader;
            auto& pages = selection.locations[i];
            if (!reader.constant() && !reader.made_up() &&
                !FindPages(*context.file, context.chunks[i], group.rows, context.begin, context.end, marks.subspan(i * parts, parts), pages))
              pages.clear();  // This reader goes over the pages itself.
          }
        } catch (const EngineError& e) {
          if (!context.CanIgnore(e)) throw;
          context.selection.reset();
          return;
        }
        UsePages(context);
      };
      if (!context.file) {
        StartStorageRead(query, index, context, find);
        return {ScanStatus::Waiting, {}, 0};
      }
      find();
    } else if (seek && !use_bounds && context.split && context.located == context.group) {
      context.interval = 0;
      context.checked_payload_index = true;
      context.selection->ranges.assign(1, {context.begin, context.end});
      UsePages(context);
    } else if (use_bounds || seek) {
      context.located.reset();
      context.interval = 0;
      context.checked_payload_index = seek;
      const auto keys = work.runtime_filters;
      StartStorageRead(query, index, context, [this, &query, &context, &layout, &group, keys, use_bounds, seek] {
        context.OpenForRead();
        auto& selection = context.selection.emplace(&resource_);
        try {
          FetchIndexes(query, context, group, selected_, use_bounds ? eager_columns_ : 0);
          if (use_bounds)
            SelectPages(*context.file, layout, group, selected_, Bounded(context), predicates_, keys,
                        context.host ? std::span<const std::shared_ptr<const BoundExpr>>{} : hints_, selection,
                        context.begin, context.end, hidden_, !context.host ? std::function<void()>{} : [&] {
                          FetchIndexes(query, context, group, std::span(selected_).subspan(eager_columns_), 0);
                        });
          if (use_bounds) {
            uint64_t left = selection.locations.empty() ? context.end - context.begin : 0;  // Without any, all pages are left.
            for (const auto& [begin, end] : selection.ranges) left += end - begin;
            indexed_rows_.fetch_add(context.end - context.begin, std::memory_order_relaxed);
            rows_left_.fetch_add(left, std::memory_order_relaxed);
          }
          if (seek && selection.locations.empty()) {
            selection.ranges.emplace_back(context.begin, context.end);
            selection.locations.resize(selected_.size());
            for (size_t i = 0; i < selected_.size(); ++i) {
              const auto c = selected_[i];
              ReadLocations(*context.file, context.chunks[i], group.Indexes(c),
                            layout.footer_start, group.rows, selection.locations[i]);
            }
            // With more parts than contexts, the next one can be in the same row group.
            if (!use_bounds && plan_.metadata.groups.size() + boundaries_.size() > contexts_.size()) context.located = context.group;
          }
        } catch (const EngineError& e) {
          if (!context.CanIgnore(e)) throw;
          context.selection.reset();
          return;
        }
        if (selection.locations.empty()) {
          context.selection.reset();
          return;
        }
        UsePages(context);
      });
      return {ScanStatus::Waiting, {}, 0};
    }
#if defined(__APPLE__)
    context.group_bytes = 0;
    if (!work.filter_plan && !plan_.positions && !context.split) PlanReadGroup(context);
    if (context.group_bytes && prefer_range_.load(std::memory_order_relaxed)) {
      StartRead(query, index);
      return {ScanStatus::Waiting, {}, 0};
    }
#endif
  }
  if (PastEnd(context)) {
    // Enough rows are known before these. A read that has just ended may have left out some columns.
    context.reading = false;
#if defined(__APPLE__)
    context.range_read = false;
    context.group_buffer = {};
    context.group_bytes = 0;
#endif
    context.filter_rows = 0;
    context.matches = {};
    const auto begin = std::exchange(context.row, context.end);
    return {ScanStatus::Skipped, {}, static_cast<uint64_t>(context.end - begin), plan_.metadata.groups[context.group].ordinal + begin};
  }
  if (context.reading) {
#if defined(__APPLE__)
    if (context.range_read) {
      auto bytes = std::move(context.group_buffer).Freeze();
      for (std::size_t c = 0; c < selected_.size(); ++c) {
        const auto& column = context.chunks[c];
        context.columns[c].input = PageInput(budget_, column.offset,
            bytes.Slice(column.offset - context.group_begin, column.length));
      }
      context.range_read = false;
    } else
#endif
    {
      for (auto& column : context.columns) {
        column.input.CompleteRead();
#if defined(__APPLE__)
        if (adaptive_io_ && context.blocking_io.preferred()) column.input.EnableReadAhead();
#endif
      }
    }
    context.reading = false;
#if defined(__APPLE__)
    context.group_bytes = 0;
#endif
  }
  const auto& group = plan_.metadata.groups[context.group];
  auto cursors = std::span(context.columns);
  if (context.observe_keys) {
    const auto& range = *plan_.coverage;
    // The build is a plain column projection. Its key cursor owns this same
    // page until the ordinary build scan consumes it, including after a yield.
    const auto slot = static_cast<size_t>(
        std::find(selected_.begin(), selected_.end(), range.column) - selected_.begin());
    auto status = Prepare(query, context, index, cursors.subspan(slot, 1), work);
    if (status != ScanStatus::Ready) return {status, {}, 0};
    context.observe_keys = false;
    const auto low = IntegerBounds(group.Column(range.column), context.layout->encodings[range.column], plan_.schema().fields[range.column].type)->first;
    if (cursors[slot].reader.ContainsConsecutiveKeys(low, group.rows) &&
        --plan_.coverage->remaining == 0) range.publish(query, range.low, range.high);
  }
  auto filters = cursors.first(EarlyColumns());
  const bool deferred = work.filter_plan != nullptr || plan_.positions != nullptr;
  auto page_rows = [](auto columns, uint64_t count) {
    for (const auto& c : columns) count = std::min<uint64_t>(count, c.reader.BatchSize());
    return static_cast<uint32_t>(count);
  };
  // Fewer rows if their texts are long. The pages of the columns are loaded. A text that is only tested in its page or
  // dictionary takes no room, and neither does one of which only the length is read.
  auto rows_with_room = [&](auto columns, uint32_t count) {
    if (std::isinf(work.room)) return count;
    const auto reads_text = [&](ColumnCursor& c) {
      const size_t slot = &c - context.columns.data();
      if (deferred && slot < eager_columns_ && !c.reader.CanFilterStrings()) return true;
      // The output has numbers. If a filter leaves too few rows for that, their texts usually take less than twice the
      // dictionary.
      if (OutputsCoded(slot) && c.reader.PaysCoded(count, count)) return false;
      return !OutputsLength(slot) &&
             (!deferred || slot >= eager_columns_ || std::ranges::find(output_columns_, slot) != output_columns_.end());
    };
    const auto texts = [&](auto bytes_of) {
      uint64_t bytes = 0;
      for (auto& c : columns)
        if (reads_text(c)) bytes += (c.reader.*bytes_of)(count);
      return static_cast<double>(bytes);
    };
    // Most batches fit even if all their texts are as long as they can be.
    auto bytes = texts(&ColumnReader::MostTextBytes);
    if (!work.Fits(count, bytes)) {
      // The batch is halved until it fits. With little memory it has far fewer rows then, and it would take longer to add up all the
      // texts that do not fit than to read those that do. So this begins with rows that fit for sure, and goes back to twice as many
      // as long as they fit too.
      const auto all = count;
      uint32_t halves = 0;
      const auto halved = [&](uint32_t times) {
        auto rows = all;
        while (times--) rows = (rows + 1) / 2;
        return rows;
      };
      for (; count > 1 && !work.Fits(count, bytes); bytes = texts(&ColumnReader::MostTextBytes)) count = halved(++halves);
      bytes = texts(&ColumnReader::NextTextBytes);
      for (; halves; --halves) {
        const auto fits = std::exchange(count, halved(halves - 1));
        const auto more = texts(&ColumnReader::NextTextBytes);
        if (!work.Fits(count, more)) {
          count = fits;
          work.cut = true;
          break;
        }
        bytes = more;
      }
    }
    if (count) work.text_bytes += bytes / count;
    return count;
  };
  auto rejected_rows = [](auto columns) {
    uint32_t count = 0;
    for (const auto& c : columns) count = std::max(count, c.reader.RejectedRows());
    return count;
  };
  // Bring columns that have fallen behind up to the current row. Pages that end
  // before the first row they are needed for, `ahead` rows further on, are not decoded.
  enum class Reading { Filter, Search, Payload };
  auto align = [&](std::span<ColumnCursor> columns, int64_t& row, uint32_t ahead, Reading reading) {
    for (;;) {
      const auto skip_rows = context.row - row + ahead;
      if (reading == Reading::Payload && !context.checked_payload_index && !context.selection &&
          !context.EarlyPayloadMatch(skip_rows) &&
          StartPayloadIndex(query, index, context, columns, skip_rows)) return ScanStatus::Waiting;
      auto status = Prepare(query, context, index, columns, work, skip_rows);
      if (status != ScanStatus::Ready || row == context.row) return status;
      auto skip = page_rows(columns, context.row - row);
      for (auto& c : columns) {
        if (reading == Reading::Search) c.reader.SkipFilterRows(skip, context.levels, context.indices);
        else c.reader.Skip(skip, context.levels, context.indices);
      }
      row += skip;
      if (query.ShouldYield()) return ScanStatus::Yield;
    }
  };
  auto skip_to = [&](int64_t row) -> ScanResult {
    const auto begin = std::exchange(context.row, row);
    return {ScanStatus::Skipped, {}, static_cast<uint64_t>(row - begin), group.ordinal + begin};
  };
  // Skip rows without the way over a slice.
  auto pass = [&](int64_t row) -> ScanResult {
    if (cutoff_) return skip_to(row);  // Each column catches up when it is next read.
    auto eager = deferred ? filters : cursors;
    auto status = Prepare(query, context, index, eager, work, row - context.row);
    if (status != ScanStatus::Ready) return {status, {}, 0};
    const auto count = page_rows(eager, std::min<uint64_t>(row - context.row, std::max(max_rows, work.unseen_rows)));
    for (auto& c : eager) c.reader.Skip(count, context.levels, context.indices);
    context.row += count;
    return {ScanStatus::Skipped, {}, count, group.ordinal + context.row - count};
  };
  if ((cutoff_ || text_cutoff_) && !context.filter_rows && !context.key_rows && Excluded(context)) return skip_to(context.end);
  uint64_t range_rows = context.end - context.row;
  if (context.selection && !context.filter_rows && !context.key_rows) {
    const auto& ranges = context.selection->ranges;
    if (context.interval < ranges.size() && context.row == ranges[context.interval].second)
      ++context.interval;
    if (context.interval == ranges.size()) {
      const auto begin = context.row;
      context.row = context.end;
      return {ScanStatus::Skipped, {}, static_cast<uint64_t>(context.end - begin), group.ordinal + begin};
    }
    const auto [start, end] = ranges[context.interval];
    if (context.row < start) return pass(start);
    range_rows = end - context.row;
    max_rows = std::min<uint64_t>(max_rows, range_rows);
  }
  if (hidden_ && !context.filter_rows && !context.key_rows) {
    // Fewer hidden rows cost less in the mask of a slice than a slice of their own.
    constexpr int64_t long_range = 4096;
    if (context.row >= context.hidden_until) {
      const auto end = context.row + static_cast<int64_t>(range_rows);
      const auto visible = std::min(NextVisible(context), end);
      if (visible == end || visible - context.row >= long_range) context.hidden_until = visible;
    }
    // This can take several calls. Pages that end before the last row to skip have no values to read.
    if (context.row < context.hidden_until) return pass(context.hidden_until);
  }
  std::optional<uint32_t> first_match;
  if (!context.filter_rows && plan_.positions) {
    if (context.pos_index == context.pos_end) {
      const auto skip = static_cast<uint64_t>(context.end - context.row);
      const auto ordinal = group.ordinal + context.row;
      context.row = context.end;
      return {ScanStatus::Skipped, {}, skip, ordinal};
    }
    const auto next_pos = static_cast<int64_t>((*plan_.positions)[context.pos_index] - group.ordinal);
    if (context.row < next_pos) {
      const auto skip = static_cast<uint64_t>(next_pos - context.row);
      const auto ordinal = group.ordinal + context.row;
      context.row = next_pos;
      return {ScanStatus::Skipped, {}, skip, ordinal};
    }
    const auto end = context.row + static_cast<int64_t>(std::min<uint64_t>(max_rows, context.end - context.row));
    auto& selected = context.position_matches;
    selected.clear();
    while (context.pos_index < context.pos_end) {
      const auto local = static_cast<int64_t>((*plan_.positions)[context.pos_index] - group.ordinal);
      if (local >= end) break;
      selected.push_back(static_cast<uint32_t>(local - context.row));
      ++context.pos_index;
    }
    context.matches = selected;
    context.filter_rows = static_cast<uint32_t>(end - context.row);
    context.filter_offset = 0;
    context.fused = false;
  }
  if (!context.filter_rows && replay_) {
    const auto& slices = replay_->groups[context.group];
    while (context.slice < slices.size() && slices[context.slice].end <= context.row) ++context.slice;
    auto end = context.row + std::min<uint64_t>(max_rows, group.rows - context.row);
    auto& selected = *work.selection;
    selected.clear();
    if (context.slice < slices.size()) {
      const auto& slice = slices[context.slice];
      end = std::min<uint64_t>(end, slice.end);
      auto first = std::lower_bound(slice.positions.begin(), slice.positions.end(), context.row);
      context.saved_offset = first - slice.positions.begin();
      for (; first != slice.positions.end() && *first < end; ++first)
        selected.push_back(*first - context.row);
    }
    context.matches = selected;
    context.filter_rows = end - context.row;
    context.filter_offset = 0;
  }
  if (cutoff_ && !context.filter_rows && context.first == Context::First::Undecided) {
    const bool pause = context.key_pause != 0;
    context.key_pause -= pause;
    context.first = context.cutoff.active() && !pause ? Context::First::Key : Context::First::Filters;
  }
  if (!context.filter_rows) {
    const bool key_first = context.first == Context::First::Key;
    auto eager = deferred ? filters : cursors;
    uint64_t rows = std::min<uint64_t>(max_rows, context.end - context.row);
    uint32_t candidate = 0;
    if (cutoff_) {
      auto key = cursors.subspan(KeySlot(), 1);
      if (key_first && !context.key_rows) {
        auto status = align(key, context.key_row, 0, Reading::Filter);
        if (status != ScanStatus::Ready) return {status, {}, 0};
        const auto count = page_rows(key, rows);
        context.key = key.front().reader.Read(count, context.levels);
        context.key_row += count;
        SelectCandidates(context, count, work);
      }
      if (key_first) {
        rows = std::min<uint64_t>(rows, context.key_rows);
        while (candidate < rows) {
          const auto bit = context.key_begin + candidate;
          const auto word = context.candidates[bit / 64] >> (bit % 64);
          if (word) { candidate += std::countr_zero(word); break; }
          candidate += 64 - bit % 64;
        }
        candidate = std::min<uint64_t>(candidate, rows);
      }
      auto status = ScanStatus::Ready;
      const bool joined = key_filter_ && !key_first && context.key_row == context.filter_row;
      if (key_filter_ && !joined) {
        eager = eager.subspan(1);
        if (!key_first) status = align(key, context.key_row, 0, Reading::Filter);
      }
      if (status == ScanStatus::Ready && candidate < rows)
        status = align(eager, context.filter_row, candidate, Reading::Filter);
      if (joined) context.key_row = context.filter_row;
      if (status != ScanStatus::Ready) return {status, {}, 0};
      if (candidate < rows) {
        const auto rejected = rejected_rows(eager);
        rows = page_rows(eager, rows);
        if (rejected) {
          // Every column catches up from the row it is at, as after the key.
          rows = std::min<uint64_t>(rows, rejected);
          candidate = rows;
        }
      }
      if (key_filter_ && !key_first) {
        eager = filters;
        rows = page_rows(eager, rows);
      }
    } else {
      uint64_t rejected = 0;
      if (context.rejecting_slot) {
        auto column = eager.subspan(*context.rejecting_slot, 1);
        auto status = Prepare(query, context, index, column, work);
        if (status != ScanStatus::Ready) return {status, {}, 0};
        rejected = column.front().reader.RejectedRows();
      }
      if (!rejected) {
        context.rejecting_slot.reset();
        auto status = Prepare(query, context, index, eager, work);
        if (status != ScanStatus::Ready) return {status, {}, 0};
        for (size_t slot = 0; slot < eager.size(); ++slot) {
          if (eager[slot].reader.RejectedRows() <= rejected) continue;
          rejected = eager[slot].reader.RejectedRows();
          context.rejecting_slot = slot;
        }
      }
      if (rejected) {
        // Other columns skip their pages inside these rows by header as well.
        rejected = std::min(rejected, range_rows);
        auto status = Prepare(query, context, index, eager, work, rejected);
        if (status != ScanStatus::Ready) return {status, {}, 0};
        for (const auto& c : eager) rejected = std::min<uint64_t>(rejected, c.reader.PageRowsLeft());
        // Skipping a part of a loaded page decodes it, so do that by the batch.
        if (std::ranges::any_of(eager, [&](const auto& c) { return !c.reader.CanSkipUnread(rejected); }))
          rejected = page_rows(eager, rejected);
        for (auto& c : eager) c.reader.Skip(rejected, context.levels, context.indices);
        return skip_to(context.row + rejected);
      }
      rows = page_rows(eager, rows);
    }
    // If the keys exclude all of these rows, the pages of the other columns can be from before them.
    const auto count = candidate < rows ? rows_with_room(eager, rows) : static_cast<uint32_t>(rows);
    context.filter_text = work.text_bytes;
    if (key_first) {
      const auto begin = context.key_begin;
      context.key_values = context.key;
      context.key.offset += count;
      context.key_rows -= count;
      context.key_begin += count;
      if (!context.key_rows) {
        context.key = {};
        context.first = Context::First::Undecided;
      }
      if (candidate >= count) return skip_to(context.row + count);
      context.mask.assign((count + 63) / 64, 0);
      for (uint32_t row = 0; row < count; row += 64) {
        const auto bit = begin + row;
        auto word = context.candidates[bit / 64] >> (bit % 64);
        if (bit % 64 && bit / 64 + 1 < context.candidates.size())
          word |= context.candidates[bit / 64 + 1] << (64 - bit % 64);
        context.mask[row / 64] = word;
      }
      if (count % 64) context.mask.back() &= UINT64_MAX >> (64 - count % 64);
    } else if (cutoff_) {
      context.first = Context::First::Undecided;
      if (candidate >= count) return skip_to(context.row + count);
      if (key_filter_) context.key_row = context.row + count;
    }
    if (deferred) work.tested_rows = count;
    context.key_ready = key_first;
    if (cutoff_) context.filter_row = context.row + count;
    context.filters.reserve(eager_columns_);
    if (key_first && key_filter_) context.filters.push_back(context.key_values);
    std::optional<SelectedPrefix> prefix;
    const auto first_row = group.ordinal + context.row;
    const bool hides = hidden_ && hidden_->Any(context.hidden_at, first_row, count);
    context.encoded_filter = key_first || late_search_ || (deferred && (hides ||
        std::ranges::any_of(filters, [](const auto& c) {
          return c.reader.CanFilterStrings();
        })));
    if (context.encoded_filter && !key_first) {
      context.mask.assign((count + 63) / 64, UINT64_MAX);
      if (count % 64) context.mask.back() >>= 64 - count % 64;
    }
    if (hides && !deferred) {
      // Choose the rows before anything is read. Their columns are read when the caller asks for them.
      const auto visible = SelectVisible(context, first_row, count);
      context.row += count;
      CountFound(first_row + count, visible.size());
      context.unread = !visible.empty();
      if (context.unread) return {ScanStatus::Ready, {}, count, first_row, visible};
      for (auto& c : eager) c.reader.Skip(count, context.levels, context.indices);
      return {ScanStatus::Skipped, {}, count, first_row};
    }
    // A hidden row leaves before the first condition, which might fail on it.
    if (hides) hidden_->Clear(context.hidden_at, first_row, count, context.mask);
    for (auto& column : eager) {
      auto& reader = column.reader;
      if (context.encoded_filter && reader.CanFilterStrings()) {
        ProfileScope filter(work.filter_profile);
        // Without terms of its own the column only supplies its IDs. An empty
        // mask keeps the reader from judging rows, nulls included.
        const auto slot = context.filters.size();
        const bool terms = !column_terms_.empty() && !column_terms_[slot].empty();
        if (!terms) context.unused_mask.assign(context.mask.size(), 0);
        context.filters.push_back(reader.FilterStrings(count, context.levels, terms ? context.mask : context.unused_mask));
      } else if (!deferred && OutputsLength(context.filters.size())) {
        context.filters.push_back(reader.ReadLengths(count, {}, context.levels, context.indices));
      } else if (!deferred) {
        context.filters.push_back(ReadColumn(context, context.filters.size(), count, {}));
      } else if (hides && plan_.schema().fields[selected_[context.filters.size()]].type.has_byte_offsets()) {
        context.filters.push_back(ReadVisibleText(context, context.filters.size(), first_row, count));
      } else context.filters.push_back(reader.Read(count, context.levels));
    }
    // A top-K without a filter keeps every row until the key is read first.
    // Somebody has to list the rows, also if they all pass: without a condition of the query that is this step.
    const bool tests_keys = !work.runtime_filters.empty() && (work.TestsKeys() || work.filter_plan->predicates.empty());
    if (context.encoded_filter || tests_keys || (cutoff_ && predicates_.empty()) ||
        (deferred && integer_membership_ && string_filters_.empty())) {
      ProfileScope filter(work.filter_profile);
      prefix = SelectScanRows(context, count, work);
    }
    for (auto& trial : work.key_trials) trial.rest -= std::min<uint64_t>(trial.rest, count);
    if (!deferred) {
      context.row += count;
      CountFound(first_row + count, count);
      // Only whole groups certify disjoint interiors for grouped sums. With hidden rows, a group can
      // begin or end without a slice that could say so.
      const bool whole = !context.split && !hidden_;
      return {ScanStatus::Ready, context.filters, count, first_row, {}, nullptr,
              whole && context.row == count, whole && context.row == group.rows};
    }
    if (work.fused_reduction && !context.encoded_filter)
      first_match = FirstRangeMatch(work, context.filters, count);
    context.fused = first_match.has_value();
    context.matches = {};
    if (!context.fused) {
      if (context.encoded_filter && !entry_filters_.empty()) prefix = SelectWithEntries(context, count, *prefix, work);
      const auto matches = prefix && (!prefix->rows || prefix->predicates == work.filter_plan->predicates.size())
          ? prefix->rows : SelectRows(*work.scratch, *work.filter_plan, context.filters, 0, count,
                                      *work.selection, work.filter_profile, prefix).size();
      context.matches = std::span(*work.selection).first(matches);
      if (!late_search_) CountFound(first_row + count, matches);
    }
    context.filter_rows = count;
    context.filter_offset = 0;
  }

  // The filter batch survives a payload I/O suspension. Its page boundaries
  // are independent of the payload pages and of the next CPU quantum.
  auto payload = cursors.subspan(eager_columns_);
  uint32_t count = std::min<uint64_t>(context.filter_rows, max_rows);
  // Long texts can have made max_rows small since the filter ran. The rows before its next match go at once: they take no
  // room, and a slice without a match does not tell the stage that its rows are short again.
  if (!context.fused)
    count = std::max<uint32_t>(count, context.matches.empty() ? context.filter_rows : context.matches.front() - context.filter_offset);
  work.text_bytes = context.filter_text;
  const auto ordinal = group.ordinal + context.row;
  if (context.fused && !first_match)
    first_match = FirstRangeMatch(work, context.filters, count);
  auto first = context.fused ? *first_match :
      context.matches.empty() ? count : context.matches.front() - context.filter_offset;
  if (late_search_ && first < count) {
    if (context.search_row <= context.row) {
      auto search = cursors.subspan(EarlyColumns(), 1);
      auto status = align(search, context.search_row, first, Reading::Search);
      if (status != ScanStatus::Ready) return {status, {}, 0};
      count = rows_with_room(search, page_rows(search, count));
      context.search_text = work.text_bytes - context.filter_text;
      if (first < count) {
        ProfileScope filter(work.filter_profile);
        FilterSearch(context, count);
        context.search_row += count;
        first = context.matches.empty() ? count : context.matches.front() - context.filter_offset;
      }
    } else {
      // Payload I/O can suspend or split an already filtered search page.
      count = std::min<uint64_t>(count, context.search_row - context.row);
      work.text_bytes += context.search_text;
    }
  }
  bool matched = first < count;
  const bool payload_key = cutoff_ && !key_filter_;
  const bool joined = payload_key && !context.key_ready && context.key_row == context.payload_row;
  if (matched && payload_key && !joined) {
    // The key has its own position until the payload next reaches the same row.
    if (!context.key_ready) {
      // StartPayloadIndex runs once per group, for the columns that lag behind.
      auto key = payload.first(1);
      auto status = align(key, context.key_row, first, Reading::Filter);
      if (status != ScanStatus::Ready) return {status, {}, 0};
      count = page_rows(key, count);
      matched = first < count;
    }
    payload = payload.subspan(1);
  }
  if (matched && !payload.empty()) {
    auto status = align(payload, context.payload_row, first, Reading::Payload);
    if (joined) context.key_row = context.payload_row;
    if (status != ScanStatus::Ready) return {status, {}, 0};
    count = rows_with_room(payload, page_rows(payload, count));
    matched = first < count;
  }
  const auto end = std::lower_bound(context.matches.begin(), context.matches.end(),
                                    context.filter_offset + count);
  auto selected = context.matches.first(end - context.matches.begin());
  context.matches = context.matches.subspan(selected.size());
  if (context.filter_offset)
    for (auto& row : selected) row -= context.filter_offset;
  context.filter_rows -= count;
  context.filter_offset += count;
  context.advance = count;
  context.row += count;
  if (!matched) return {ScanStatus::Skipped, {}, count, ordinal};
  context.payload_row = context.row;
  if (payload_key && !context.key_ready) context.key_row = context.row;
  if (context.fused) {
    if (std::ranges::all_of(payload, [count](const auto& c) { return c.reader.CanBorrow(count); }))
      return {ScanStatus::Ready, context.filters, count, ordinal};
    // Encoded payloads cost work per row. Hydrate just the survivors even
    // when the aggregate could consume a fully decoded pair of columns.
    auto survivors = SelectRows(*work.scratch, *work.filter_plan, context.filters, 0, count,
                                *work.selection, work.filter_profile);
    return {ScanStatus::Ready, context.filters, count, ordinal, survivors};
  }
  return {ScanStatus::Ready, context.filters, count, ordinal, selected};
}

void State::FilterSearch(Context& context, uint32_t count) {
  const auto c = EarlyColumns();
  auto& reader = context.columns[c].reader;
  const auto end = std::lower_bound(context.matches.begin(), context.matches.end(),
                                    context.filter_offset + count);
  auto selected = context.matches.first(end - context.matches.begin());
  context.filters.resize(eager_columns_);
  auto& values = context.filters[c];
  values = {};
  const bool encoded = reader.CanFilterStrings();
  if (encoded) {
    context.mask.assign((count + 63) / 64, 0);
    for (auto index : selected) {
      const auto row = index - context.filter_offset;
      context.mask[row / 64] |= uint64_t{1} << (row % 64);
    }
    values = reader.FilterStrings(count, context.levels, context.mask);
  } else {
    values = reader.Read(count, context.levels);
  }
  // Compact towards the end so untouched candidates on later pages stay
  // contiguous with this slice without copying the entire tail each time.
  auto kept = std::remove_if(selected.rbegin(), selected.rend(), [&](auto index) {
    const auto row = index - context.filter_offset;
    if (encoded) return !(context.mask[row / 64] & (uint64_t{1} << (row % 64)));
    const auto text = StringAt(values, row);
    return !text || !string_filters_.back().Matches(*text);
  });
  context.matches = context.matches.subspan(kept.base() - selected.begin());
  CountFound(plan_.metadata.groups[context.group].ordinal + context.row + count, selected.end() - kept.base());
}

// Find the predicates that read one string column and nothing else. The column
// can stay encoded only if no other predicate needs its text beside another column.
void State::BindEntryFilters() {
  const auto first = string_filters_.size();
  auto only_column = [&](const BoundExpr& expr) -> std::optional<size_t> {
    std::optional<size_t> only;
    bool one = true;
    VisitColumnRefs(expr, [&](size_t c) { one &= !only || *only == c; only = c; });
    if (!one || !only || !plan_.schema().fields[selected_[*only]].type.is_text()) return {};
    return only;
  };
  std::vector<bool> needs_text(eager_columns_);
  for (const auto& expr : predicates_.subspan(first))
    if (!only_column(*expr)) VisitColumnRefs(*expr, [&](size_t c) { needs_text[c] = true; });
  for (size_t i = first; i < predicates_.size(); ++i) {
    const auto column = only_column(*predicates_[i]);
    if (!column || needs_text[*column]) continue;
    auto& filter = entry_filters_.emplace_back(EntryFilter{i, *column, {}});
    filter.plan.predicates.push_back(RemapColumns(predicates_[i], [](size_t) { return size_t{0}; }));
  }
  errors_wait_ = !entry_filters_.empty() && std::ranges::any_of(predicates_.first(predicates_.size() - 1), [](const auto& e) { return CanFailOnAnyRow(*e); });
}

// Predicates run in order. One that a dictionary can answer interrupts the ordinary evaluation of those around it.
SelectedPrefix State::SelectWithEntries(Context& context, uint32_t count, SelectedPrefix prefix, ScanWork& work) {
  const auto first = prefix;
  auto& selection = *work.selection;
  std::pmr::vector<uint32_t> before(selection.get_allocator().resource());
  if (errors_wait_ && first.rows < count) before.assign(selection.begin(), selection.begin() + first.rows);
  try {
    for (size_t i = 0; i < entry_filters_.size() && prefix.rows; ++i) {
      const auto& entry = entry_filters_[i];
      if (entry.predicate < prefix.predicates || !context.columns[entry.column].reader.CanFilterStrings()) continue;
      if (prefix.predicates < entry.predicate)
        prefix.rows = SelectRows(*work.scratch, *work.filter_plan, context.filters, 0, count, selection,
                                 work.filter_profile, prefix, entry.predicate).size();
      if (prefix.rows) prefix.rows = SelectEntries(context, i, prefix.rows, work);
      prefix.predicates = entry.predicate + 1;
    }
    return prefix;
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::Invalid || !errors_wait_) throw;
  }
  // The error counts only if no other predicate drops the row. SelectRows() can tell once it has all of them, and texts.
  if (first.rows == count) {
    before.resize(count);
    std::iota(before.begin(), before.end(), uint32_t{0});
  }
  std::ranges::copy(before, selection.begin());
  auto columns = context.filters;
  for (size_t slot = 0; slot < eager_columns_; ++slot)
    if (const auto& reader = context.columns[slot].reader; HasEntryFilter(slot) && reader.CanFilterStrings())
      columns[slot] = reader.EntriesOfRows(columns[slot], before, count);
  // Some of the entries were marked as known before the error.
  for (auto& answers : context.answers) {
    answers.known.clear();
    answers.entries_known = 0;
  }
  return {work.filter_plan->predicates.size(), SelectRows(*work.scratch, *work.filter_plan, columns, 0, count, selection,
                                                          work.filter_profile, first).size()};
}

// Forget the previous dictionary's answers. If most of its entries served one
// row each, testing entries saved nothing, so read a growing number of row
// groups as text before trying again.
void State::PlanEntryFilters(Context& context) {
  if (entry_filters_.empty()) return;
  context.entry_pauses.resize(eager_columns_);
  for (size_t column = 0; column < eager_columns_; ++column) {
    auto& pause = context.entry_pauses[column];
    pause.groups -= pause.groups != 0;
    uint64_t rows = 0, entries = 0;
    for (size_t i = 0; i < context.answers.size(); ++i) {
      if (entry_filters_[i].column != column) continue;
      rows += context.answers[i].rows;
      entries += context.answers[i].entries_known;
    }
    if (rows < 1024) continue;
    if (entries > rows / 4 * 3) pause.groups = pause.backoff = std::min(pause.backoff * 2, 64u);
    else pause.backoff = 1;
  }
  context.answers.clear();
  for (size_t i = 0; i < entry_filters_.size(); ++i) context.answers.emplace_back(&resource_);
}

// Narrow the selected rows by one entry filter. Only entries that a selected
// row uses are evaluated, so a value that no row needs cannot raise an error,
// and no value is evaluated more often than the rows would have asked.
size_t State::SelectEntries(Context& context, size_t filter, size_t active, ScanWork& work) {
  ProfileScope profile(work.filter_profile);
  const auto& entry = entry_filters_[filter];
  const auto& reader = context.columns[entry.column].reader;
  const auto rows = std::span(*work.selection).first(active);
  const auto* ids = reinterpret_cast<const uint32_t*>(context.filters[entry.column].values.data());
  auto& answers = context.answers[filter];
  const auto entries = reader.DictionarySize();
  if (answers.known.empty()) {
    answers.known.assign(entries / 32 + 1, 0);
    answers.passes.assign(entries / 32 + 1, 0);
  }
  auto passing = [&](const Column& values, size_t count) {
    return SelectRows(*work.scratch, entry.plan, {&values, 1}, 0, count, context.passing_entries, nullptr);
  };
  auto test_null = [&] {
    answers.null = !passing(MakeStrings(budget_, 1, 4, [](size_t) { return StringValue{}; }), 1).empty();
  };
  answers.rows += active;
  auto& fresh = context.new_entries;
  fresh.clear();
  bool null_row = false;
  for (const auto row : rows) {
    const auto id = ids[row];
    if (id == UINT32_MAX) {
      null_row = true;
    } else if (const auto bit = 1u << (id % 32); !(answers.known[id / 32] & bit)) {
      answers.known[id / 32] |= bit;
      fresh.push_back(id);
    }
  }
  // If every row brings a new entry, the answers are in row order.
  const bool in_order = fresh.size() == active;
  size_t kept = 0;
  for (size_t begin = 0; begin < fresh.size();) {
    // The condition can make long texts of the entries, so it gets as many at a time as fit.
    auto end = begin;
    double bytes = 0;
    for (; end < fresh.size(); ++end) {
      const auto size = work.row_bytes + reader.EntryBytes(fresh[end]);
      if (end > begin && bytes + size > work.entry_room) break;
      bytes += size;
    }
    const auto part = std::span(fresh).subspan(begin, end - begin);
    for (const auto i : passing(reader.DictionaryEntries(part), part.size())) {
      answers.passes[part[i] / 32] |= 1u << (part[i] % 32);
      if (in_order) rows[kept++] = rows[begin + i];
    }
    answers.entries_known += part.size();
    begin = end;
  }
  if (in_order && active) return kept;
  if (null_row && !answers.null) test_null();
  if (answers.entries_known == entries && !answers.null && !answers.null_fails) {
    // With an answer for null as well, later batches need no row loop. A
    // failure here belongs to no row, so leave it to a row that is null.
    if (!plan_.schema().fields[selected_[entry.column]].nullable) answers.null = false;
    else try {
      test_null();
    } catch (const EngineError& error) {
      if (error.code() == ErrorCode::Cancelled) throw;
      answers.null_fails = true;
    }
  }
  for (const auto row : rows) {
    const auto id = ids[row];
    rows[kept] = row;
    kept += id == UINT32_MAX ? *answers.null : (answers.passes[id / 32] >> (id % 32)) & 1;
  }
  return kept;
}

// Apply the first entry filters to the mask when every answer is known, and
// return how many were applied.
size_t State::ApplyKnownAnswers(Context& context, uint32_t count) {
  size_t applied = 0;
  for (; applied < entry_filters_.size(); ++applied) {
    const auto& entry = entry_filters_[applied];
    const auto& reader = context.columns[entry.column].reader;
    auto& answers = context.answers[applied];
    if (entry.predicate != string_filters_.size() + applied || !reader.CanFilterStrings() || answers.known.empty() ||
        answers.entries_known != reader.DictionarySize() || !answers.null) break;
    answers.rows += count;
    const auto* ids = context.filters[entry.column].values.data();
    for (uint32_t row = 0; row < count; row += 64) {
      auto& word = context.mask[row / 64];
      if (!word) continue;
      const auto lanes = std::min(64u, count - row);
      auto passes = DictionaryMask(ids + size_t{row} * 4, lanes, answers.passes);
      if (*answers.null) {
        for (uint32_t lane = 0; lane < lanes; ++lane) {
          uint32_t id;
          std::memcpy(&id, ids + size_t{row + lane} * 4, 4);
          passes |= uint64_t{id == UINT32_MAX} << lane;
        }
      }
      word &= passes;
    }
  }
  return applied;
}

SelectedPrefix State::SelectScanRows(Context& context, uint32_t count, ScanWork& work) {
  auto& selection = *work.selection;
  if (selection.size() < count) {
    selection.clear();
    selection.reserve(count);
    selection.resize(count);
  }
  // Encoding can change independently by column and page. Evaluate the
  // remaining prefix terms on the surviving rows.
  const std::span<const StringPredicate> strings = context.encoded_filter
      ? std::span(string_filters_).first(string_filters_.size() - late_search_) : std::span<StringPredicate>{};
  for (const auto& p : strings) {
    if (context.columns[p.column].reader.CanFilterStrings()) continue;
    const auto& values = context.filters[p.column];
    for (size_t i = 0; i < context.mask.size(); ++i) {
      auto word = context.mask[i];
      while (word) {
        const auto bit = std::countr_zero(word);
        auto text = StringAt(values, i * 64 + bit);
        if (!text || !p.Matches(*text)) context.mask[i] &= ~(uint64_t{1} << bit);
        word &= word - 1;
      }
    }
  }
  const bool membership = integer_membership_ && strings.size() == string_filters_.size();
  const size_t consumed = strings.size() + late_search_ + membership +
      (context.encoded_filter ? ApplyKnownAnswers(context, count) : 0);
  auto ranges = BindScanRanges(predicates_.subspan(consumed), context.filters, 0);
  auto prefix = consumed + ranges.predicates;
  const std::byte* left = nullptr;
  const std::byte* right = nullptr;
  // Intersect a date comparison with join membership before emitting row
  // positions. Nullable pairs use the ordinary predicate evaluator.
  if (prefix < predicates_.size()) {
    const auto& term = *predicates_[prefix];
    if (term.op == Op::Less && term.left->op == Op::Column && term.right->op == Op::Column &&
        term.left->type == Type::Date32 && term.right->type == Type::Date32) {
      const auto& a = context.filters[term.left->column];
      const auto& b = context.filters[term.right->column];
      if (!a.validity.size() && !b.validity.size()) {
        left = a.values.data() + a.offset * sizeof(int32_t);
        right = b.values.data() + b.offset * sizeof(int32_t);
        ++prefix;
      }
    }
  }
  size_t matches = 0;
  auto select = [&]<bool measure>() {
    uint64_t tested = 0, retained = 0;
    for (uint32_t start = 0; start < count; start += 64) {
      const auto lanes = std::min(64u, count - start);
      auto word = context.encoded_filter ? context.mask[start / 64] : UINT64_MAX >> (64 - lanes);
      for (const auto& range : ranges.view()) word &= RangeMask(range, start, lanes);
      auto intersect = [&](size_t c, const RuntimeFilter& filter) {
        const auto& column = context.filters[c];
        const auto key_lanes = key_lanes_[c];
        const auto offset = column.offset + start;
        const auto* values = column.values.data() + key_lanes.width * offset;
        if (std::popcount(word) <= 8) {
          // Earlier predicates already rejected most lanes. Probe only the
          // surviving keys instead of gathering a bitmap word for every lane.
          auto remaining = word;
          while (remaining) {
            const auto lane = std::countr_zero(remaining);
            if (!filter.Contains(key_lanes.Load(values + key_lanes.width * lane))) word &= ~(uint64_t{1} << lane);
            remaining &= remaining - 1;
          }
        } else {
          word &= filter.Mask(values, key_lanes, lanes);
        }
        if (column.validity.size())
          word &= ValidityMask(reinterpret_cast<const uint8_t*>(column.validity.data()), offset, lanes);
      };
      if (word && membership) intersect(membership_column_, *integer_membership_);
      if constexpr (measure) {
        auto rows = std::popcount(word);
        tested += rows;
        for (size_t k = 0; k < work.runtime_filters.size() && word; ++k) {
          if (work.Rests(k)) continue;
          intersect(work.runtime_filters[k].column, *work.runtime_filters[k].filter);
          const auto left = std::popcount(word);
          if (k < work.key_trials.size()) work.key_trials[k].tested += rows, work.key_trials[k].left_out += rows - left;
          rows = left;
        }
        retained += rows;
      }
      if (word && left)
        word &= PairMask(left + start * sizeof(int32_t), right + start * sizeof(int32_t),
                         sizeof(int32_t), lanes, true);
      while (word) {
        selection[matches++] = start + std::countr_zero(word);
        word &= word - 1;
      }
    }
    if constexpr (measure) {
      if (auto* op = work.scan_profile) {
        ProfileSlot::Add(op->op.runtime_filter_rows_in, tested);
        ProfileSlot::Add(op->op.runtime_filter_rows_pruned, tested - retained);
      }
    }
  };
  if (work.TestsKeys()) {
    select.template operator()<true>();
  } else if (context.encoded_filter || !ranges.view().empty() || membership || left) {
    select.template operator()<false>();
  } else {
    for (uint32_t row = 0; row < count; ++row) selection[row] = row;
    matches = count;
  }
  return {prefix, matches};
}

bool State::TryReadPair(Context& context, size_t a, size_t b, bool allow_gap) {
  if (context.chunks[b].offset < context.chunks[a].offset) std::swap(a, b);
  const auto& left = context.chunks[a];
  const auto& right = context.chunks[b];
  const auto left_end = left.offset + left.length;
  if (left_end > right.offset || (left_end != right.offset && !allow_gap)) return false;
  auto& first = context.columns[a].input;
  auto& second = context.columns[b].input;
  if (first.read_offset() + static_cast<int64_t>(first.read_size()) != left_end) return false;
  const int64_t raw_gap = second.read_offset() - left_end;
  if (raw_gap < 0 || static_cast<uint64_t>(raw_gap) > std::numeric_limits<size_t>::max()) return false;
  const auto gap = static_cast<size_t>(raw_gap);
  if (left_end == right.offset) {
    // Preserve the smaller overlap allowance for an already-consumed prefix.
    if (gap > 2 * PageInput::kLookahead ||
        gap > std::min(first.read_size(), second.read_size()) / 4) return false;
  } else {
    // Cross a physical gap only for complete chunks. The scratch vector
    // aliases the second destination, so even a short second chunk bounds it.
    if (first.read_offset() != left.offset || second.read_offset() != right.offset ||
        static_cast<int64_t>(second.read_size()) != right.length ||
        gap > (64U << 10) || gap > second.read_size() ||
        gap > (first.read_size() + second.read_size()) / 2) return false;
    // A deferred payload must stay unread even if it fits in the gap.
    for (const auto& other : context.chunks) {
      if (other.offset < right.offset && other.offset + other.length > left_end) return false;
    }
  }
  context.vectored->ReadPair(first.read_offset(), first.read_buffer(), gap, second.read_buffer());
  first.CompleteRead();
  second.CompleteRead();
  return true;
}

// Runs `body`, which reads the file of the context. Until it is done, the context belongs to its thread: one of the
// I/O pool, or a thread of its own if the application reads, because that can take any time. The runtime does not
// bind the context to such a read, so that it can go on with what the stage holds back. See Next().
template <class Body>
void State::StartStorageRead(QueryState& query, std::size_t index, Context& context, Body body) {
  if (!context.host) {
    query.StartIO(Caller(index), std::move(body));
    return;
  }
  auto& reads = host_reads_[index];
  reads.store(true, std::memory_order_relaxed);
  // The stage can be gone before the read is over, for example a part of a UNION ALL under a LIMIT.
  query.StartHostCall([this, keep = owner_->Keep(), &query, &reads, body = std::move(body)] {
    if (stopped_.load(std::memory_order_acquire)) return;
    try {
      body();
    } catch (...) {
      // After a stop, what the application throws is only its way to stop. If the stop came from an error, the query
      // has that one. Nobody reads on in this context, so it stays with this call.
      if (stopped_.load(std::memory_order_acquire)) return;
      throw;
    }
    reads.store(false, std::memory_order_release);
    query.Wake();
  });
}

void State::RequestCancel() noexcept {
  if (stopped_.exchange(true, std::memory_order_acq_rel)) return;
  CancelledTokens to_tell;
  cancel_.Cancel(to_tell);
  to_tell.Tell();
}

std::vector<size_t> State::Bounded(const Context& context) const {
  std::vector<size_t> places(eager_columns_);
  std::iota(places.begin(), places.end(), size_t{0});
  // An application that reads its files itself gets no further requests for the index of another column.
  if (!context.host) for (const auto slot : hint_slots_) if (std::ranges::find(places, slot) == places.end()) places.push_back(slot);
  return places;
}

// Whether all columns of the row group cost less than a look at its index, which would be a request of its own. Only for
// a query with plenty of memory: the index can keep a page away that is short in the file and long in memory, and how
// long depends on its encoding. So every column counts with its pages and 16 bytes for each row, which is enough for
// the values or offsets and what a decoder needs beside them. The file must say how long its texts are, because some
// encodings leave out what a text has in common with the one before. A context that has only a part of the group needs
// the index to find that.
bool State::SkipsIndex(const Context& context) const {
  constexpr int64_t kRowBytes = 16;
  const auto& limits = HostReadAhead();
  const int64_t window = limits.window;
  if (!context.host || context.split || !window || WindowBytes(context) < window) return false;
  const auto& group = plan_.metadata.groups[context.group];
  int64_t bytes = limits.cheap, memory = window;  // What is left of both.
  for (size_t slot = 0; slot < selected_.size(); ++slot) {
    const auto c = selected_[slot];
    if (context.columns[slot].reader.made_up()) continue;
    const auto& column = group.Column(c);
    if (column.uncompressed_bytes < 0 || group.rows > memory / kRowBytes) return false;
    if (context.layout->schema.fields[c].type.has_byte_offsets() && column.logical_string_bytes < 0) return false;
    bytes -= column.length;
    memory -= group.rows * kRowBytes;
    if (bytes < 0 || column.uncompressed_bytes > memory || column.logical_string_bytes > memory) return false;
    memory -= std::max(column.uncompressed_bytes, column.logical_string_bytes);
  }
  return true;
}

// How much a context can read ahead now, or nothing if that is too little to be worth it. The windows that it has count.
// The rest of its share is for decoding, pages that it holds and the stages after this one. `most` can allow more than usual.
int64_t State::WindowBytes(const Context& context, int64_t most) const {
  constexpr int64_t kLeast = 256 << 10;
  const auto& state = *budget_->state();
  std::lock_guard lock(state.ledger->mutex);
  // Fewer can be allowed now than still read what they have begun, and more than the scan has parts.
  const auto readers = std::max(std::min(allowed_.load(std::memory_order_relaxed), contexts_.size()), size_t{counts_->readers.load(std::memory_order_relaxed)});
  const int64_t share = (state.reservation - state.Used()) / readers / 4;
  const int64_t window = HostReadAhead().window;
  const auto bytes = std::min(share, window ? std::max(window, most) : 0) - static_cast<int64_t>(context.windows->bytes());
  return bytes < kLeast ? 0 : bytes;
}

// Gets `wanted` in few requests, several at once, which take at most `room` bytes. Only requests with some of `urgent`:
// what else is wanted must not hold back the rows of this one. Without room or memory for them, the reads that follow ask
// for each range alone.
void State::FetchRanges(QueryState& query, Context& context, std::vector<FileRange> wanted, std::span<const FileRange> urgent,
                        std::span<const FileRange> needed, int64_t room, size_t exact) {
  constexpr int64_t kSmall = 64 << 10;
  // Of the whole scan at the same time, unless it has more contexts.
  constexpr size_t kAtOnce = 32;
  const auto& limits = HostReadAhead();
  const auto can_wait = [&](const FileRange& request) {
    return std::ranges::none_of(urgent, [&](const FileRange& range) { return range.begin < request.end && request.begin < range.end; });
  };
  const auto plan = [&](int64_t always, int64_t gap) {
    auto requests = PlanRequests(wanted, always, gap, limits.request);
    std::erase_if(requests, can_wait);
    int64_t bytes = 0;
    for (const auto& request : requests) bytes += request.size();
    if (bytes > room) requests.clear();
    return requests;
  };
  // What lies between two of the first `exact` ranges was read before, or is read later. So no request brings it along.
  auto parts = PlanRequests({wanted.begin(), wanted.begin() + static_cast<std::ptrdiff_t>(exact)}, 0, 0, limits.request);
  std::erase_if(parts, can_wait);
  for (const auto& part : parts) room -= part.size();
  wanted.erase(wanted.begin(), wanted.begin() + static_cast<std::ptrdiff_t>(exact));
  auto requests = plan(kSmall, limits.cheap);
  if (requests.empty()) requests = plan(0, 0);
  if (room >= 0) requests.insert(requests.end(), parts.begin(), parts.end());
  try {
    context.host->Fetch(requests, needed, budget_, std::clamp<size_t>(kAtOnce / threads_, 1, 8),
                        [&](size_t helpers, const std::function<void()>& work) { query.ShareHostCall(helpers, work); });
  } catch (const EngineError& error) {
    if (!context.CanIgnore(error)) throw;
  }
}

// The index blocks of `columns`. With `bounds`, they decide first which rows are left, and only for those does the scan
// need the blocks of the other columns. These come along if they are near.
void State::FetchIndexes(QueryState& query, Context& context, const RowGroup& group, std::span<const size_t> columns, size_t bounds) {
  if (!context.host) return;
  const auto room = WindowBytes(context);
  if (!room) return;
  std::vector<FileRange> blocks;
  size_t urgent = 0;
  const auto add = [&](IndexBlock block) {
    if (!block.valid(context.layout->footer_start) || block.length > kLargestIndex) return;
    if (const FileRange range{block.offset, block.offset + block.length}; !context.windows->Has(range)) blocks.push_back(range);
  };
  for (size_t i = 0; i < columns.size(); ++i) {
    const auto& indexes = group.Indexes(columns[i]);
    if (i < bounds) add(indexes.bounds);
    add(indexes.offsets);
    if (i + 1 == bounds) urgent = blocks.size();
  }
  if (!urgent) urgent = blocks.size();
  FetchRanges(query, context, blocks, std::span(blocks).first(urgent), blocks, room);
}

static bool NeedsNoFile(const ColumnReader& reader) { return reader.made_up() || reader.constant(); }

// A nested column reads a page of each of its leaves for every piece. So all leaves get the next parts of them together, and a part is as large as
// what is left of the leaf beside what is left of the others. Then all of them run out at about the same row. Before rows that it passes, it reads one
// leaf after the other instead.
int64_t State::PlanNested(const Context& context, size_t column, bool ends_early, size_t pending, std::vector<FileRange>& wanted, std::vector<FileRange>& urgent) const {
  const auto& input = context.columns[column].input;
  const auto& nested = *context.columns[column].reader.nested_reader();
  auto rest = nested.Rest(input);
  std::erase_if(rest, [&](const auto& leaf) { return leaf.range.begin < 0 || leaf.range.end > context.file->size(); });
  int64_t all = 0, soon = 0, held = 0;
  std::vector<int64_t> ahead;
  for (const auto& leaf : rest) {
    all += leaf.range.size(), soon += leaf.soon;
    held += ahead.emplace_back(std::min(context.windows->Ahead(leaf.range.begin), leaf.range.size()));
  }
  if (rest.empty()) return 0;
  const int64_t cheap = HostReadAhead().cheap;
  // If all rows are read, each leaf can have a long request. Otherwise a few pages do, and nobody knows whether more are needed.
  const bool reads_all = context.allow_chunk_read && !ends_early;
  const auto room = WindowBytes(context, reads_all || nested.passes() ? static_cast<int64_t>(rest.size()) * HostReadAhead().request.load() : soon) / static_cast<int64_t>(pending);
  const auto part = std::min(static_cast<double>(room + held) / static_cast<double>(all), 1.0);
  auto left = room;
  for (size_t i = 0; i < rest.size() && left > 0; ++i) {
    const auto& [range, page, needs] = rest[i];
    // Whole pages, or the leaf has to ask for the other half of the last one before the others need anything.
    const int64_t pages = std::llround(static_cast<double>(range.size()) * part / static_cast<double>(page));
    auto target = nested.passes() ? std::max(needs, cheap) : part == 1.0 ? range.size() : std::max(needs, pages * page);
    if (target + cheap / 2 > range.size()) target = range.size();  // The rest would be a request of its own.
    // What it has still lasts for a while. To fill up each bit would take many requests.
    if (i && ahead[i] >= needs && ahead[i] > target / 2) continue;
    auto size = target - ahead[i];
    if (!i) size = std::max(size, static_cast<int64_t>(input.read_size()) - ahead[i]);
    size = std::min(size, left);
    if (size <= 0) continue;
    wanted.push_back({range.begin + ahead[i], range.begin + ahead[i] + size});
    // Perhaps the query ends with these rows. Then a second request for the leaf can wait until somebody needs it.
    urgent.push_back(wanted.back());
    if (!reads_all && !nested.passes()) urgent.back().end = std::min(urgent.back().end, std::max(range.begin + needs, urgent.back().begin + 1));
    left -= size;
  }
  return room;
}

// The pages that the waiting columns need now, and those that they need later in this row group, as far as there is
// memory. A column that nobody waits for is read later, because perhaps no row of it is needed. It comes along if it is
// small and lies beside the others.
void State::ReadHostPages(Context& context) {
  auto& query = *context.io_query;
  const auto& group = plan_.metadata.groups[context.group];
  const int64_t cheap = HostReadAhead().cheap;
  std::vector<FileRange> wanted, urgent, needed;
  bool has_nested = false;
  for (size_t i = 0; i < context.columns.size(); ++i) {
    const auto& [input, reader] = context.columns[i];
    if (NeedsNoFile(reader)) continue;
    if (const auto* nested = reader.nested_reader()) {
      has_nested = true;
      for (const auto& leaf : nested->Rest(input)) needed.push_back(leaf.range);
      continue;
    }
    const auto& chunk = context.chunks[i];
    const auto begin = input.pending() ? input.read_offset() : 0;
    needed.push_back({std::max(chunk.offset, begin), chunk.offset + chunk.length});
  }
  std::erase_if(needed, [&](const FileRange& range) { return range.begin < 0 || range.end <= range.begin || range.end > context.file->size(); });
  auto room = WindowBytes(context);
  if (!room && !context.windows->empty()) {
    // The other leaves of a nested column still need what they have.
    if (has_nested) context.windows->Keep(needed);
    else context.windows->Clear();
    room = WindowBytes(context);
  }
  const auto pending = std::ranges::count_if(context.columns, [](const auto& column) { return column.input.pending(); });
  const auto each = room / std::max<int64_t>(pending, 1);
  const bool ends_early = end_row_.load(std::memory_order_relaxed) < group.ordinal + static_cast<uint64_t>(context.end);
  int64_t nested_room = 0;
  for (size_t i = 0; has_nested && i < context.columns.size(); ++i)
    if (context.columns[i].input.pending() && context.columns[i].reader.nested_reader())
      nested_room += PlanNested(context, i, ends_early, static_cast<size_t>(pending), wanted, urgent);
  const auto planned = wanted.size();
  for (size_t i = 0; room && i < context.columns.size(); ++i) {
    const auto& [input, reader] = context.columns[i];
    if (NeedsNoFile(reader) || !input.pending() || reader.nested_reader()) continue;
    const auto begin = input.read_offset();
    urgent.push_back({begin, begin + static_cast<int64_t>(input.read_size())});
    // What comes next in the chunk. With locations, that is only the rest of this page or of a dictionary.
    const auto most = context.allow_chunk_read ? each : std::min(each, cheap);
    wanted.push_back({begin, std::max(urgent.back().end, begin + std::min(input.part_end() - begin, most))});
    auto left = most - wanted.back().size();
    const auto add = [&](int64_t offset, int64_t size) {
      left -= size;
      if (left < 0) return false;
      if (wanted.back().end == offset) wanted.back().end += size;  // There can be very many pages.
      else wanted.push_back({offset, offset + size});
      return left > 0;
    };
    if (!context.allow_chunk_read) continue;
    for (const auto& page : input.locations()) {
      if (page.offset < wanted.back().end || page.first_row >= context.end) continue;
      const auto until = page.first_row + page.rows;
      const auto keeps = [&](const auto& range) { return range.first < until && range.second > page.first_row; };
      if (context.selection && std::ranges::none_of(context.selection->ranges, keeps)) continue;
      if (!add(page.offset, page.size)) break;
    }
  }
  if (room && context.allow_chunk_read && !context.selection && context.row == context.begin && !context.split) {
    auto spare = room;
    for (size_t i = planned; i < wanted.size(); ++i) spare -= wanted[i].size();
    spare = std::min(spare, cheap);
    for (size_t i = eager_columns_; i < context.chunks.size(); ++i) {
      const auto& chunk = context.chunks[i];
      const FileRange late{chunk.offset, chunk.offset + chunk.length};
      const auto beside = [&](const FileRange& range) { return late.begin - range.end <= cheap && range.begin - late.end <= cheap; };
      if (context.columns[i].input.pending() || NeedsNoFile(context.columns[i].reader) || late.size() > spare || std::ranges::none_of(wanted, beside)) continue;
      wanted.push_back(late);
      spare -= late.size();
    }
  }
  if (room || nested_room) FetchRanges(query, context, std::move(wanted), urgent, needed, room + nested_room, planned);
  for (auto& column : context.columns) {
    if (query.IsTerminal() || PastEnd(context)) return;
    if (column.input.pending()) context.host->Read(column.input.read_offset(), column.input.read_buffer());
  }
}

void State::ReadPending(Context& context) {
  if (context.io_query->IsTerminal() || PastEnd(context)) return;
  if (context.host) return ReadHostPages(context);
  context.OpenForRead();
  uint32_t chunk_limit = 0;
  if (context.allow_chunk_read && context.blocking_io.preferred()) {
    const auto& state = *budget_->state();
    std::lock_guard lock(state.ledger->mutex);
    const auto share = (state.reservation - state.Used()) / threads_;
    // Leave room for decoding, held filter pages and downstream operators.
    // Divide one eighth of the remaining grant across contexts and columns.
    if (share >= (8U << 20))
      chunk_limit = std::min<uint64_t>(512U << 10, share / 8 / context.columns.size());
  }
  if (chunk_limit)
    for (auto& column : context.columns) column.input.WidenProbe(chunk_limit);

#if defined(__linux__)
  // Linux guesses what comes next from the last reads, but does not know where a column ends or which pages no row needs.
  // So the scan asks for just the bytes that it will need. All columns come first, for the disk can read them at once.
  // But if somebody has set it to read far ahead, it goes on beyond the row group, and that can be worth more.
  if (context.vectored && context.blocking_io.preferred() && !context.SystemReadsAhead()) {
    int64_t end_row = context.end;
    if (const auto& pages = context.selection; pages && context.interval < pages->ranges.size()) end_row = pages->ranges[context.interval].second;
    // If a limit ends in this row group, only the pages tell where. Then it asks for no more than what it reads now.
    const bool ends_early = end_row_.load(std::memory_order_relaxed) < plan_.metadata.groups[context.group].ordinal + static_cast<uint64_t>(end_row);
    const auto ahead = ends_early ? 0 : PageInput::kReadAhead;
    for (size_t slot = 0; slot < context.columns.size(); ++slot) {
      if (context.io_query->IsTerminal()) return;
      auto& [input, reader] = context.columns[slot];
      if (!input.pending()) continue;
      // A column that is read after the filter may need only a few pages, and one without an index does not tell where the
      // rows are that the index of another one has ruled out.
      const bool all = (slot < eager_columns_ || input.expects_all()) && reader.NeedsAllPages() &&
          !(context.selection && input.locations().empty());
      if (const auto [offset, bytes] = input.Expected(ahead, all, end_row); bytes)
        context.vectored->Prepare(offset, bytes);
    }
  }
#endif

  // Only the active phase has pending cursors. Under a tight grant retain
  // the existing adjacent filter-body pairs, which need no extra storage.
  const bool allow_gap = chunk_limit && context.columns.size() <= 16;
  size_t pair_end = 0;
  if (context.selection || nested_selected_) pair_end = 0; // A gap may contain an excluded page.
  else if (context.vectored && allow_gap) pair_end = context.columns.size();
  else if (context.vectored && context.pair_filters) pair_end = eager_columns_;
  for (size_t a = 0; a < context.columns.size(); ++a) {
    if (context.io_query->IsTerminal() || PastEnd(context)) return;
    auto& input = context.columns[a].input;
    if (!input.pending()) continue;
    if (context.blocking_io.preferred()) {
      for (size_t b = a + 1; b < pair_end; ++b) {
        if (context.columns[b].input.pending() && TryReadPair(context, a, b, allow_gap)) break;
      }
      if (input.pending()) context.file->Read(input.read_offset(), input.read_buffer());
    } else {
      auto bytes = input.read_buffer();
      const auto start = std::chrono::steady_clock::now();
      context.file->Read(input.read_offset(), bytes);
      context.blocking_io.Observe(std::chrono::steady_clock::now() - start);
#if defined(__APPLE__)
      if (adaptive_io_ && context.blocking_io.preferred()) prefer_range_.store(true, std::memory_order_relaxed);
#endif
    }
  }
}

ScanStatus State::Prepare(QueryState& query, Context& context, std::size_t index,
                          std::span<ColumnCursor> cursors, ScanWork& work, uint64_t skip_rows) {
  auto& available_bytes = work.read_bytes;
  for (;;) {
    if (available_bytes <= (384U << 10) && query.ShouldYield())
      return ScanStatus::Yield;
    bool pending = false, blocked = false;
    for (auto& column : cursors) {
      if (!column.input.pending()) continue;
      if (query.IsTerminal()) return ScanStatus::Waiting;
      if (!context.file || !context.file->CanReadAvailable()) {
        blocked = true;
      } else if (available_bytes) {
        auto bytes = column.input.read_buffer();
        bytes = bytes.first(std::min(bytes.size(), available_bytes));
        available_bytes -= bytes.size();
        context.unverified = true;
        const auto read = context.file->ReadAvailable(column.input.read_offset(), bytes);
        column.input.AdvanceRead(read);
        blocked |= read < bytes.size();
      }
      pending |= column.input.pending();
    }
    if (query.IsTerminal()) return ScanStatus::Waiting;
    if (pending) {
      if (!blocked) return ScanStatus::Yield;
#if defined(__APPLE__)
      if (context.group_bytes) {
        StartRead(query, index);
        return ScanStatus::Waiting;
      }
#endif
      context.pair_filters = work.filter_plan && eager_columns_ >= 2 && eager_columns_ <= 16 &&
          cursors.data() == context.columns.data() && cursors.size() == eager_columns_;
      // An early survivor in this batch will hydrate the payload. Preserve
      // page-level skipping when whole filter batches or a long prefix failed,
      // and for position fetches so sparse lookups never widen into chunk reads.
      context.allow_chunk_read =
          (!plan_.positions && (!skip_rows || context.EarlyPayloadMatch(skip_rows))) || context.dense_positions;
      context.reading = true;
      context.io_query = &query;
      StartStorageRead(query, index, context, [this, &context] { ReadPending(context); });
      return ScanStatus::Waiting;
    }
#if defined(__APPLE__)
    // Cached probes can complete without an I/O task. Parsing ends range eligibility.
    if (!context.initial_prepare) context.group_bytes = 0;
    context.initial_prepare = false;
#endif
    // Finish a suspended owner before another column can replace its decoder
    // state or open a second window.
    const bool resumed = std::ranges::any_of(cursors, [](const auto& c) { return c.reader.owns_decoder(); });
    if (resumed) for (auto& column : cursors) {
      if (!column.reader.owns_decoder()) continue;
      while (!column.reader.Prepare(column.input, work.decode_bytes, skip_rows)) {
        if (!column.reader.decoding()) break;
        if (query.IsTerminal()) return ScanStatus::Waiting;
        if (query.ShouldYield()) return ScanStatus::Yield;
        work.decode_bytes = ScanWork::decode_quantum_bytes;
      }
    }
    bool ready = true;
    for (auto& column : cursors) {
      if (resumed && column.input.pending()) { ready = false; continue; }
      while (!column.reader.Prepare(column.input, work.decode_bytes, skip_rows)) {
        if (!column.reader.decoding()) { ready = false; break; }
        if (query.IsTerminal()) return ScanStatus::Waiting;
        if (query.ShouldYield()) return ScanStatus::Yield;
        work.decode_bytes = ScanWork::decode_quantum_bytes;
      }
      // Each column can start in a different page. Skip complete pages by
      // offset or header, then advance the decoder inside the boundary page.
      if (context.begin && column.reader.PageRowsLeft() && !column.reader.SkipPrefix(context.levels, context.indices)) {
        ready = false;
        if (query.ShouldYield()) return ScanStatus::Yield;
      }
    }
    if (ready) break;
  }
  return ScanStatus::Ready;
}

std::optional<std::span<const Column>> State::BorrowOutput(std::size_t index, uint32_t rows) {
  auto& context = contexts_[index];
  if (!lengths_.empty()) return {};
  for (auto c : output_columns_)
    if (c >= eager_columns_ && !context.columns[c].reader.CanBorrow(rows)) return {};
  return ReadOutput(context, rows);
}

std::optional<std::span<const Column>> State::ReadNarrowDecimalOutput(std::size_t index, uint32_t rows) {
  auto& context = contexts_[index];
  for (auto c : output_columns_)
    if (!context.columns[c].reader.PrivateWidth()) return {};
  std::array<ColumnReader::ReadBuffers, 2> factors;
  if (output_columns_.size() > factors.size()) return {};
  // Own all storage before consuming either factor. Other contexts share the
  // same budget and may allocate between the two reads.
  try {
    context.output.reserve(output_columns_.size());
    bool needs_levels = false;
    for (std::size_t i = 0; i < output_columns_.size(); ++i) {
      const auto c = output_columns_[i];
      if (c < eager_columns_) continue;
      factors[i] = context.columns[c].reader.ReserveRead(rows);
      needs_levels |= factors[i].validity.size() != 0;
    }
    if (needs_levels) context.levels.reserve(rows);
  } catch (const EngineError& error) {
    if (error.code() == ErrorCode::ResourceLimit) return {};
    throw;
  }
  return ReadOutput(context, rows, factors);
}

std::span<const Column> State::ReadOutput(Context& context, uint32_t rows,
                                         std::span<ColumnReader::ReadBuffers> buffers) {
  auto& output = context.output;
  output.reserve(output_columns_.size());
  for (std::size_t i = 0; i < output_columns_.size(); ++i) {
    const auto c = output_columns_[i];
    output.push_back(c < eager_columns_ ? context.filters[c] : context.columns[c].reader.Read(
        rows, context.levels, buffers.empty() ? ColumnReader::ReadBuffers{} : std::move(buffers[i])));
  }
  return output;
}

// The length of each selected string, or of all of them. A filter may have left
// its column as dictionary IDs, page offsets or decoded strings. Only decoded
// strings are ever read without a selection.
Column State::LengthOutput(Context& context, size_t slot, uint32_t rows,
                           std::optional<std::span<const uint32_t>> selection) {
  auto& reader = context.columns[slot].reader;
  if (slot >= eager_columns_ || context.unread) return reader.ReadLengths(rows, selection, context.levels, context.indices);
  const auto& strings = context.filters[slot];
  if (context.encoded_filter && reader.CanFilterStrings()) return reader.GatherLengths(strings, *selection);
  const size_t count = selection ? selection->size() : rows;
  OutputColumn output(budget_, {"", Type::Int64, strings.validity.size() != 0, {}}, count);
  Write(output, Type::Int64, count, [&](uint64_t i) { return strings.offset + (selection ? (*selection)[i] : i); },
        [&](uint64_t row) { return StringOffset(strings, row + 1) - StringOffset(strings, row); },
        [&](uint64_t row) { return bits::GetBit(reinterpret_cast<const uint8_t*>(strings.validity.data()), row); });
  return output.Finish();
}

Column State::ReadColumn(Context& context, size_t slot, uint32_t rows, std::optional<std::span<const uint32_t>> selection) {
  auto& reader = context.columns[slot].reader;
  if (OutputsCoded(slot))
    if (auto coded = reader.ReadCoded(rows, selection, context.levels, context.indices)) return std::move(*coded);
  return selection ? reader.ReadSelected(rows, *selection, context.levels, context.indices) : reader.Read(rows, context.levels);
}

ScanOutput State::Hydrate(std::size_t index, uint32_t rows,
                          std::span<const uint32_t> selection) {
  auto& context = contexts_[index];
  auto& output = context.output;
  output.reserve(output_columns_.size());
  const size_t read = context.unread ? 0 : eager_columns_;  // Columns that Next has read.
  bool compact = true;
  if (replay_) {
    const auto& slice = replay_->groups[context.group][context.slice];
    for (size_t i = 0; i < output_columns_.size(); ++i) {
      if (saved_columns_[i] != SelectedRows::absent) {
        auto col = slice.columns[saved_columns_[i]];
        col.offset += context.saved_offset;
        output.push_back(std::move(col));
      } else if (OutputsLength(output_columns_[i])) {
        output.push_back(LengthOutput(context, output_columns_[i], rows, selection));
      } else {
        output.push_back(ReadColumn(context, output_columns_[i], rows, selection));
      }
    }
    context.saved_offset += selection.size();
    return {output, true};
  }
  if (!saving_ && !selection.empty() && selection.size() < rows) {
    compact = false;
    for (auto c : output_columns_) {
      if (c >= read && !context.columns[c].reader.CanBorrow(rows)) { compact = true; break; }
    }
  }
  if (context.encoded_filter) compact = true;
  for (auto c : output_columns_) {
    if (OutputsLength(c)) {
      output.push_back(LengthOutput(context, c, rows, compact ? std::optional(selection) : std::nullopt));
    } else if (context.encoded_filter && c < read && context.columns[c].reader.CanFilterStrings()) {
      auto& reader = context.columns[c].reader;
      auto coded = OutputsCoded(c) ? reader.GatherCoded(context.filters[c], rows, selection) : std::nullopt;
      output.push_back(coded ? std::move(*coded) : reader.GatherStrings(context.filters[c], selection));
    } else if (c < read) {
      output.push_back(!compact || selection.size() == rows ? context.filters[c] :
          GatherColumn(budget_, plan_.metadata.schema.fields[selected_[c]], context.filters[c], selection,
                       preserve_storage_));
    } else if (context.key_ready && c == KeySlot()) {
      output.push_back(selection.size() == rows ? context.key_values :
          GatherColumn(budget_, plan_.metadata.schema.fields[selected_[c]], context.key_values, selection,
                       preserve_storage_));
    } else {
      output.push_back(ReadColumn(context, c, rows, compact ? std::optional(selection) : std::nullopt));
    }
  }
  if (saving_) saving_->Save(budget_, context.group, context.row - rows, rows, selection, output);
  return {output, compact};
}
}  // namespace
std::shared_ptr<File> OpenFile(const std::string& path) {
  return std::make_shared<LocalFile>(path);
}
std::shared_ptr<ScanPlan> MakeScan(std::shared_ptr<File> file, std::shared_ptr<MemoryLedger> ledger,
    std::optional<std::vector<std::string>> columns, uint32_t range_rows, const Share& share, bool binary_as_string) {
  auto plan = std::make_shared<Plan>(std::move(file), std::move(ledger), columns, share, binary_as_string);
  if (!range_rows) throw EngineError(ErrorCode::Invalid, "Parquet range size must be positive");
  plan->range_rows = range_rows;
  return plan;
}
std::shared_ptr<ScanPlan> MakeScan(const std::vector<ScanFile>& files, std::shared_ptr<MemoryLedger> ledger,
    std::optional<std::vector<std::string>> columns, uint32_t range_rows, const Share& share, const TableColumns* table,
    FileScanOptions options) {
  const auto& path = files.front().path;
  const auto& file = files.front().file;
  if (!table && std::ranges::any_of(files, [](const auto& f) { return !f.values.empty(); }))
    throw EngineError(ErrorCode::Invalid, "ParquetFile::values needs the columns of the table in ParquetScanOptions");
  if (!(table && table->by_id()) && std::ranges::any_of(files, [](const auto& f) { return f.field_ids != nullptr; }))
    throw EngineError(ErrorCode::Invalid, "ParquetFile::field_ids needs ParquetColumn::field_ids in ParquetScanOptions");
  // A single file gives the scan its schema otherwise.
  const auto plan = files.size() > 1 || table || options.hive_partitioning || !options.filename_column.empty() ? std::make_shared<Plan>(files, ledger, std::move(columns), share, table, options) :
      std::make_shared<Plan>(file ? file : OpenFile(path), ledger, columns, share, options.binary_as_string);
  plan->range_rows = range_rows;
  size_t ranges = 0;
  for (const auto& f : files) ranges += f.hidden.size();
  if (ranges) {
    std::vector<uint64_t> rows(files.size());
    for (const auto& group : plan->metadata.groups) rows[group.file_index] += group.rows;
    auto hidden = std::make_shared<HiddenRows>(ranges);
    uint64_t first = 0;
    for (size_t f = 0; f < files.size(); first += rows[f++])
      hidden->Add(files[f].hidden, first, rows[f], files[f].file ? files[f].file->path() : std::string_view(files[f].path));
    hidden->Charge(std::move(ledger));
    plan->hidden = std::move(hidden);
  }
  return plan;
}
}  // namespace quixote::detail::parquet_scan

namespace quixote {
namespace {

using detail::parquet_scan::LocalFile;

// The footers that a statement has read, or registering a table.
struct OpenedParquet final : detail::OpenedFiles {
  std::shared_ptr<const detail::parquet_scan::BoundMetadata> bound;
  std::optional<LocalFile::Version> version;  // Of a single file. Several have theirs in `bound`.
};

// The footers of a new scan, unless one of the files could change without a trace. `now` is
// from before the files were opened.
std::shared_ptr<const OpenedParquet> KeepFooters(const detail::parquet_scan::Plan& plan,
                                                 std::chrono::system_clock::time_point now) {
  auto kept = std::make_shared<OpenedParquet>();
  kept->bound = plan.bound;
  if (plan.file) {
    kept->version = static_cast<const LocalFile&>(*plan.file).version();
    if (!LocalFile::Settled(*kept->version, now)) return nullptr;
    plan.bound->data.columns->CountIn(kept->held);
    return kept;
  }
  for (const auto& part : plan.bound->parts)
    if (!LocalFile::Settled(*part->version, now)) return nullptr;
  // One constant stands for a column in all files that do not have it.
  std::unordered_set<const detail::parquet_scan::MadeUpColumn*> made_up;
  for (const auto& part : plan.bound->parts) {
    const auto& columns = *part->layout.columns;
    columns.CountIn(kept->held);
    for (size_t c = 0; c < plan.schema().fields.size(); ++c)
      if (const auto* column = columns.MadeUp(c); column && made_up.insert(column).second) kept->held->Add(column->held_bytes());
  }
  return kept;
}

// A scan over footers that were read before, or null if a file is not the same any more. The
// paths may be relative, and the working directory may have changed.
std::shared_ptr<detail::parquet_scan::Plan> UseFooters(const OpenedParquet& kept, const std::vector<std::string>& paths) {
  using detail::parquet_scan::Plan;
  if (kept.version) {
    auto file = std::make_shared<LocalFile>(paths.front());
    if (file->version() != *kept.version) return {};
    return std::make_shared<Plan>(std::move(file), kept.bound);
  }
  for (size_t f = 0; f < paths.size(); ++f) {
    // The scan opens the files by the paths in `parts`. Reading the footers would have opened them
    // here. NFS asks its server about a file when it is opened, but not for each look at its path.
    const auto& part = *kept.bound->parts[f];
    if (detail::PathText(std::filesystem::absolute(detail::PathFromText(paths[f]))) != part.path) return {};
    try {
      if (LocalFile(part.path).version() != part.version) return {};
    } catch (const detail::FileError& error) {
      throw detail::FileError(error.error(), paths[f]);  // By the name that the caller knows.
    }
  }
  return std::make_shared<Plan>(nullptr, kept.bound);
}

// Who reads all columns of the files. SQL has names for them, and says so where a query needs one that cannot be read. For
// others, these are an error at once.
enum class Reader { Sql, Other };

std::shared_ptr<detail::ScanPlan> OpenParquet(const Session& session, const std::vector<detail::parquet_scan::ScanFile>& files,
                                              std::optional<std::vector<std::string>> columns,
                                              const detail::parquet_scan::TableColumns* table = nullptr, detail::FileScanOptions options = {},
                                              Reader reader = Reader::Other) {
  if (files.empty()) throw EngineError(ErrorCode::Invalid, "ScanParquet requires at least one file");
  const auto binding = detail::RuntimeAccess::Bind(session);
  auto ledger = detail::RuntimeAccess::Ledger(binding);
  detail::parquet_scan::Share share;
  if (detail::RuntimeAccess::CpuCapacity(binding) > 1)
    share.run = [&](size_t helpers, const std::function<void()>& work) {
      detail::RuntimeAccess::Share(binding, helpers, work);
    };
  share.run_waiting = [&](size_t helpers, const std::function<void()>& work) {
    detail::RuntimeAccess::ShareWaiting(binding, helpers, work);
  };
  auto scan = detail::parquet_scan::MakeScan(files, std::move(ledger), std::move(columns), detail::parquet_scan::kRangeRows, share, table,
                                             options);
  if (const auto unread = scan->unread(); unread && reader != Reader::Sql)
    throw EngineError(unread->front().code, unread->front().why + ". Choose the columns to read, without this one");
  return scan;
}

std::shared_ptr<detail::ScanPlan> OpenParquet(const Session& session, const std::vector<std::string>& paths,
                                              std::optional<std::vector<std::string>> columns, detail::FileScanOptions options,
                                              Reader reader = Reader::Other) {
  std::vector<detail::parquet_scan::ScanFile> files;
  files.reserve(paths.size());
  for (const auto& path : paths) files.push_back({.path = path});
  return OpenParquet(session, files, std::move(columns), nullptr, options, reader);
}

Query ScanExpandedParquet(const Session& session, const std::vector<std::string>& expanded,
                          std::optional<std::vector<std::string>> columns, detail::FileScanOptions options = {},
                          Reader reader = Reader::Other) {
  if (!columns || !options.hive_partitioning)
    return detail::QueryAccess::Make(session, std::make_shared<detail::Input>(OpenParquet(session, expanded, std::move(columns), options, reader)));
  // Some of the names are those of folders. As in SQL, a column that cannot be read is only an error if it is one of `columns`.
  auto all = OpenParquet(session, expanded, std::nullopt, options, Reader::Sql);
  if (columns->empty()) {  // The folders are checked, and the rows still count.
    options.hive_partitioning = false;
    return detail::QueryAccess::Make(session, std::make_shared<detail::Input>(OpenParquet(session, expanded, std::move(columns), options, reader)));
  }
  std::vector<Expr> some;
  for (const auto& name : *columns) {
    if (std::ranges::count(*columns, name) > 1) throw EngineError(ErrorCode::Invalid, "duplicate Parquet column: " + name);
    if (std::ranges::find(all->schema().fields, name, &Field::name) == all->schema().fields.end()) {
      const auto unread = all->unread();
      const auto bad = unread ? std::ranges::find(*unread, name, &detail::UnreadColumn::name) : detail::UnreadColumns::const_iterator{};
      if (unread && bad != unread->end()) throw EngineError(bad->code, bad->why);
      throw EngineError(ErrorCode::Invalid, "unknown Parquet column: " + name);
    }
    some.push_back(Col(name));
  }
  return detail::QueryAccess::Make(session, std::make_shared<detail::Input>(std::move(all))).Select(std::move(some));
}

// Reads the footers for SQL. The session keeps them for its next statements.
std::shared_ptr<detail::ScanPlan> OpenAndKeepParquet(const Session& session, const std::vector<std::string>& paths,
                                                     const detail::FileScanOptions& options = {}) {
  const auto now = std::chrono::system_clock::now() + detail::parquet_scan::footer_clock_ahead;
  auto scan = OpenParquet(session, paths, std::nullopt, options, Reader::Sql);
  detail::CatalogAccess::Get(session)->KeepOpened("parquet", paths, options,
                                                  KeepFooters(static_cast<const detail::parquet_scan::Plan&>(*scan), now));
  return scan;
}

void RegisterExpandedParquet(Session& session, std::string name, std::vector<std::string> expanded,
                             const std::vector<std::string>& primary_key = {}) {
  if (expanded.empty()) throw EngineError(ErrorCode::Invalid, "RegisterParquet requires at least one path");
  EnableParquetSql(session);
  // First what can fail without harm. Once the name reads the new files, this must not throw.
  const auto scan = OpenAndKeepParquet(session, expanded);
  detail::CatalogAccess::RegisterFileEntry(session, "parquet", std::move(name), std::move(expanded), scan->schema(),
                                           false, primary_key, scan->unread());
}

}  // namespace

Query ScanParquet(const Session& session, const std::string& path,
    std::optional<std::vector<std::string>> columns) {
  return ScanExpandedParquet(session, detail::CatalogAccess::ExpandFilePath(path, "parquet"), std::move(columns));
}
Query ScanParquet(const Session& session, const std::vector<std::string>& paths,
    std::optional<std::vector<std::string>> columns) {
  return detail::parquet_scan::ScanParquetPaths(session, paths, std::move(columns), {});
}
Query detail::parquet_scan::ScanParquetPaths(const Session& session, const std::vector<std::string>& paths,
                                             std::optional<std::vector<std::string>> columns, FileScanOptions options) {
  if (paths.empty()) throw EngineError(ErrorCode::Invalid, "ScanParquet requires at least one path");
  std::vector<std::string> expanded;
  expanded.reserve(paths.size());
  for (const auto& p : paths) {
    auto ex = detail::CatalogAccess::ExpandFilePath(p, "parquet");
    expanded.insert(expanded.end(), ex.begin(), ex.end());
  }
  return ScanExpandedParquet(session, expanded, std::move(columns), options);
}
// `cancel` is for the footers.
static std::vector<detail::parquet_scan::ScanFile> Inputs(const Session& session, std::vector<ParquetFile> files,
                                                          const CancelToken& cancel) {
  const auto ledger = detail::RuntimeAccess::Ledger(detail::RuntimeAccess::Bind(session));
  std::vector<detail::parquet_scan::ScanFile> inputs;
  inputs.reserve(files.size());
  const auto times = std::make_shared<detail::parquet_scan::RequestTimes>();
  for (auto& [path, file, hidden, values, field_ids] : files) {
    if (path.empty() == !file)
      throw EngineError(ErrorCode::Invalid, "a ParquetFile needs either a path or a file");
    if (path.find('\0') != std::string::npos) throw EngineError(ErrorCode::Invalid, "Parquet path contains null byte");
    auto& input = inputs.emplace_back();
    input.path = std::move(path);
    input.hidden = std::move(hidden);
    input.values = std::move(values);
    input.field_ids = std::move(field_ids);
    if (!file) continue;
    // The runtime reports the bytes as imported for as long as the scan holds them.
    if (const auto* memory = dynamic_cast<const detail::parquet_scan::BytesFile*>(file.get())) {
      auto bytes = detail::Buffer::Import(ledger, std::const_pointer_cast<void>(memory->owner), memory->bytes);
      input.file = std::make_shared<detail::parquet_scan::BytesInMemory>(std::move(bytes), memory->name());
    } else {
      input.file = std::make_shared<detail::parquet_scan::HostFile>(std::move(file), cancel, times);
    }
  }
  return inputs;
}

// Runs `plan` with a token for the reads of footers. If the application makes them, they can take any time. Then
// Session::Cancel() and Close() have to find what is planned here, as they find a statement.
template <class F>
static Query PlanFiles(const Session& session, const std::vector<ParquetFile>& files, F plan) {
  if (std::ranges::all_of(files, [](const ParquetFile& file) {
        return !file.file || dynamic_cast<const detail::parquet_scan::BytesFile*>(file.file.get());
      })) return plan(CancelToken{});
  return detail::ActiveStatement::Plan(session, [&](const detail::ActiveStatement& statement) {
    return statement.AskHost([&](const BindContext& context) { return plan(context.cancel()); });
  });
}

Query ScanParquet(const Session& session, std::vector<ParquetFile> files,
    std::optional<std::vector<std::string>> columns) {
  return PlanFiles(session, files, [&](const CancelToken& cancel) {
    return detail::QueryAccess::Make(session, std::make_shared<detail::Input>(
        OpenParquet(session, Inputs(session, std::move(files), cancel), std::move(columns))));
  });
}

Query ScanParquet(const Session& session, std::vector<ParquetFile> files, ParquetScanOptions options) {
  const detail::FileScanOptions of_files{.binary_as_string = options.binary_as_string, .union_by_name = options.union_by_name, .hive_partitioning = options.hive_partitioning};
  if (options.columns.empty()) {
    if (!options.file_number_column.empty() || !options.row_number_column.empty())
      throw EngineError(ErrorCode::Invalid, "the numbers of files and rows need the list of columns in ParquetScanOptions");
    return PlanFiles(session, files, [&](const CancelToken& cancel) {
      return detail::QueryAccess::Make(session, std::make_shared<detail::Input>(
          OpenParquet(session, Inputs(session, std::move(files), cancel), std::nullopt, nullptr, of_files)));
    });
  }
  if (options.union_by_name) throw EngineError(ErrorCode::Invalid, "union_by_name of ParquetScanOptions is for a scan without a list of columns");
  if (options.hive_partitioning)
    throw EngineError(ErrorCode::Invalid, "hive_partitioning of ParquetScanOptions is for a scan without a list of columns. ParquetFile::values gives a file its values");
  const detail::parquet_scan::TableColumns table(std::move(options), detail::RuntimeAccess::Ledger(detail::RuntimeAccess::Bind(session)));
  if (files.empty()) return session.FromTable(Table::FromBatches(table.schema(), {}));
  return PlanFiles(session, files, [&](const CancelToken& cancel) {
    return detail::QueryAccess::Make(session, std::make_shared<detail::Input>(
        OpenParquet(session, Inputs(session, std::move(files), cancel), std::nullopt, &table, of_files)));
  });
}

std::shared_ptr<RandomAccessFile> MemoryFile(std::span<const std::byte> bytes, std::shared_ptr<const void> owner,
                                             std::string name) {
  if (bytes.size() > INT64_MAX) throw EngineError(ErrorCode::Invalid, "file is too large");
  if (!bytes.empty() && !owner.use_count()) throw EngineError(ErrorCode::Invalid, "MemoryFile needs an owner of the bytes");
  return std::make_shared<detail::parquet_scan::BytesFile>(bytes, std::move(owner), std::move(name));
}

void EnableParquetSql(Session& session) {
  detail::FileFormatSqlHooks hooks;
  // Catalog entries and read_parquet(...) pass already-expanded file paths; do not
  // re-run glob expansion on them or a deleted literal like file[1].parquet could match file1.parquet.
  hooks.scan = [](const Session& s, const std::vector<std::string>& paths, const detail::FileScanOptions& options) {
    const auto catalog = detail::CatalogAccess::Get(s);
    std::shared_ptr<detail::ScanPlan> scan;
    if (const auto kept = catalog->FindOpened("parquet", paths, options)) {
      const auto drop = [&] { catalog->DropOpened("parquet", paths, options, *kept); };
      try {
        scan = UseFooters(static_cast<const OpenedParquet&>(*kept), paths);
      } catch (...) {
        drop();
        throw;
      }
      if (!scan) drop();  // Reading the files again can fail.
    }
    if (!scan) scan = OpenAndKeepParquet(s, paths, options);
    return detail::QueryAccess::Make(s, std::make_shared<detail::Input>(std::move(scan)));
  };
  hooks.inspect = [](const Session& s, const std::vector<std::string>& paths) {
    return ScanExpandedParquet(s, paths, std::nullopt, {}, Reader::Sql).schema();
  };
  hooks.write = [](const Query& query, const std::string& path, const detail::CopyWriteOptions& copy,
                   ExecutionOptions options, const std::function<bool()>& cancelled) {
    ParquetWriteOptions wo;
    wo.overwrite = copy.overwrite;
    wo.compression_level = copy.compression_level;
    wo.bloom_filter_columns = copy.bloom_filter_columns;
    wo.bloom_filter_false_positive_ratio = copy.bloom_filter_false_positive_ratio;
    wo.bloom_filter_max_bytes = copy.bloom_filter_max_bytes;
    if (!copy.compression.empty()) wo.compression = detail::ParquetCodec(copy.compression).value();  // The parser has checked it.
    return detail::parquet_write::StartWrite(query, detail::parquet_write::OpenWriteFile(path, wo.overwrite, cancelled),
                                             wo, options);
  };
  detail::CatalogAccess::SetFormatHooks(session, "parquet", std::move(hooks));
}

void RegisterParquet(Session& session, std::string name, const std::string& path) {
  RegisterExpandedParquet(session, std::move(name), detail::CatalogAccess::ExpandFilePath(path, "parquet"));
}

void RegisterParquet(Session& session, std::string name, const std::vector<std::string>& paths) {
  detail::parquet_scan::RegisterParquetWithKey(session, std::move(name), paths, {});
}

void detail::parquet_scan::RegisterParquetWithKey(Session& session, std::string name, const std::vector<std::string>& paths,
                                                  const std::vector<std::string>& primary_key) {
  if (paths.empty()) throw EngineError(ErrorCode::Invalid, "RegisterParquet requires at least one path");
  std::vector<std::string> expanded;
  expanded.reserve(paths.size());
  for (const auto& p : paths) {
    auto ex = detail::CatalogAccess::ExpandFilePath(p, "parquet");
    expanded.insert(expanded.end(), ex.begin(), ex.end());
  }
  RegisterExpandedParquet(session, std::move(name), std::move(expanded), primary_key);
}
}  // namespace quixote
