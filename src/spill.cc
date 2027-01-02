// SPDX-License-Identifier: MIT
#include "spill.h"
#include "profile.h"
#include "text_hash.h"
#include "utf8.h"
#include "file_error.h"
#include "path_text.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <string_view>
#if defined(_WIN32)
#include "win32.h"
#else
#include <fcntl.h>
#include <unistd.h>
#include <sys/resource.h>
#include <sys/stat.h>
#endif

namespace quixote::detail {
namespace {
[[noreturn]] void IoError(const char* action) {
  const auto error = std::error_code(errno, std::generic_category());
  throw EngineError(ErrorCode::IO, std::string("spill ") + action + ": " + error.message());
}
#if defined(_WIN32)
[[noreturn]] void WinError(const char* action, DWORD error = GetLastError()) {
  throw EngineError(ErrorCode::IO, std::string("spill ") + action + ": " + win32::ErrorText(error));
}
[[noreturn]] void DirectoryError(const char* action, const std::filesystem::path& directory, DWORD error) {
  const std::error_code code(static_cast<int>(error), std::system_category());
  throw FileError(code, std::string("spill ") + action + ": " + code.message(), PathText(directory));
}
HANDLE Native(SpillHandle file) { return reinterpret_cast<HANDLE>(file); }
bool IsFull(DWORD error) { return error == ERROR_DISK_FULL || error == ERROR_HANDLE_DISK_FULL; }
#else
[[noreturn]] void DirectoryError(const char* action, const std::filesystem::path& directory, int error = errno) {
  const std::error_code code(error, std::generic_category());
  throw FileError(code, std::string("spill ") + action + ": " + code.message(), PathText(directory));
}
bool IsFull(int error) { return error == ENOSPC || error == EDQUOT; }
#endif

// No part of the directory may be a link, so that nobody can lead the files
// elsewhere. Some systems have their temporary directory behind one, so the
// message names the path that works.
[[noreturn]] void LinkError(const std::filesystem::path& link, const std::filesystem::path& directory) {
  auto message = "spill open directory: " + PathText(link) + " is a link";
  std::error_code error;
  if (std::filesystem::is_directory(link, error)) {
    const auto resolved = std::filesystem::weakly_canonical(directory, error);
    // Windows treats some folders as links that resolve to themselves.
    if (!error && resolved != directory) message += ", pass the resolved path " + PathText(resolved);
  }
  throw EngineError(ErrorCode::IO, message);
}

constexpr uint64_t magic = 0x32505345544f5851ULL;
struct FrameHash {
  uint64_t value = 14695981039346656037ULL;
  void AddField(std::span<const std::byte> bytes) {
    if (bytes.empty()) return;
    // Writer and reader visit logical fields in the same order, regardless
    // of how staging buffers split their I/O. Files live within one process.
    const std::string_view field(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    value = (value ^ HashText(field)) * 1099511628211ULL;
  }
};
}  // namespace

#if defined(_WIN32)
// Each run's name is removed as soon as it is created, as unlinkat() does elsewhere;
// volumes without POSIX-style deletion remove it when the handle closes instead.
// As with O_NOFOLLOW elsewhere, no component of the directory may be a link
// (a reparse point); this check is by name rather than through open handles.
SpillDirectory::SpillDirectory(const std::filesystem::path& path) {
  if (path.native().find(wchar_t(0)) != std::wstring::npos)
    throw EngineError(ErrorCode::Invalid, "spill directory contains a null character");
  std::error_code error;
  path_ = std::filesystem::absolute(path, error);
  if (error) DirectoryError("create directory", path, error.value());
  std::filesystem::path prefix = path_.root_path();
  for (const auto& part : path_.relative_path()) {
    prefix /= part;
    const DWORD attributes = GetFileAttributesW(prefix.c_str());
    if (attributes == INVALID_FILE_ATTRIBUTES) break;  // created below
    if (attributes & FILE_ATTRIBUTE_REPARSE_POINT) LinkError(prefix, path_);
  }
  std::filesystem::create_directories(path_, error);
  if (error) DirectoryError("create directory", path_, error.value());
  CloseHandle(Native(Create()));  // Check the same create operation used by queries.
}
SpillDirectory::~SpillDirectory() = default;

SpillHandle SpillDirectory::Create(bool* full, bool*) const {
  static std::atomic<uint64_t> counter{};
  for (;;) {
    const auto name = path_ / (L"quixote-" + std::to_wstring(GetCurrentProcessId()) + L"-" +
                               std::to_wstring(counter.fetch_add(1, std::memory_order_relaxed)));
    const HANDLE file = CreateFileW(name.c_str(), GENERIC_READ | GENERIC_WRITE, FILE_SHARE_DELETE, nullptr,
                                    CREATE_NEW,
                                    FILE_ATTRIBUTE_TEMPORARY | FILE_FLAG_DELETE_ON_CLOSE | FILE_FLAG_OVERLAPPED,
                                    nullptr);
    if (file == INVALID_HANDLE_VALUE) {
      const auto error = GetLastError();
      if (full) *full = IsFull(error);
      if (error != ERROR_FILE_EXISTS) DirectoryError("create", path_, error);
      continue;
    }
    // A POSIX-style delete removes the name when the handle that requests it closes,
    // while the run's own handle stays usable.
    const HANDLE remover = CreateFileW(name.c_str(), DELETE, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                                       nullptr, OPEN_EXISTING, 0, nullptr);
    if (remover != INVALID_HANDLE_VALUE) {
      FILE_DISPOSITION_INFO_EX remove{FILE_DISPOSITION_FLAG_DELETE | FILE_DISPOSITION_FLAG_POSIX_SEMANTICS};
      SetFileInformationByHandle(remover, FileDispositionInfoEx, &remove, sizeof(remove));
      CloseHandle(remover);
    }
    return reinterpret_cast<SpillHandle>(file);
  }
}
#else
SpillDirectory::SpillDirectory(const std::filesystem::path& path) : path_(path) {
  if (path.native().find(char(0)) != std::string::npos)
    throw EngineError(ErrorCode::Invalid, "spill directory contains a null character");
  constexpr int flags = O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_DIRECTORY;
  fd_ = open(path.is_absolute() ? "/" : ".", flags);
  if (fd_ < 0) DirectoryError("open directory", path);
  try {
    auto prefix = path.root_path();
    for (const auto& part : path.relative_path()) {
      if (part.empty() || part == ".") continue;
      prefix /= part;
      int child = openat(fd_, part.c_str(), flags);
      if (child < 0 && errno == ENOENT) {
        if (mkdirat(fd_, part.c_str(), 0700) < 0 && errno != EEXIST) DirectoryError("create directory", prefix);
        child = openat(fd_, part.c_str(), flags);
      }
      if (child < 0) {
        const int error = errno;
        struct stat status;
        if (!fstatat(fd_, part.c_str(), &status, AT_SYMLINK_NOFOLLOW) && S_ISLNK(status.st_mode)) LinkError(prefix, path);
        DirectoryError("open directory", prefix, error);
      }
      close(fd_);
      fd_ = child;
    }
    shared_ = std::make_unique<SharedSpillFile>(*this);  // This also checks the same create/unlink operation used by queries.
  } catch (...) {
    close(fd_);
    throw;
  }
}
SpillDirectory::~SpillDirectory() { close(fd_); }

int SpillDirectory::Create(bool* full, bool* crowded) const {
  static std::atomic<uint64_t> counter{};
  for (;;) {
    char name[96];
    std::snprintf(name, sizeof(name), "quixote-%ld-%llu", static_cast<long>(getpid()),
                  static_cast<unsigned long long>(counter.fetch_add(1, std::memory_order_relaxed)));
    int fd = openat(fd_, name, O_CREAT | O_EXCL | O_NOFOLLOW | O_RDWR | O_CLOEXEC, 0600);
    if (fd < 0) {
      if (errno == EEXIST || errno == EINTR) continue;
      if (crowded && (errno == EMFILE || errno == ENFILE)) return *crowded = true, -1;
      if (full) *full = IsFull(errno);
      DirectoryError("create", path_);
    }
    while (unlinkat(fd_, name, 0) < 0) {
      if (errno == EINTR) continue;
      const int error = errno;
      close(fd);
      errno = error;
      IoError("unlink");
    }
    return fd;
  }
}
#endif

#if !defined(_WIN32)
namespace {
std::atomic<uint64_t> own_files{0};  // of all runtimes
// A quarter of what the process may open. The application has files too, and so have the tables of the queries.
uint64_t MostOwnFiles() {
  rlimit limit;
  const bool known = ::getrlimit(RLIMIT_NOFILE, &limit) == 0 && limit.rlim_cur != RLIM_INFINITY;
  return std::min<uint64_t>(TestSpillLimits().own_files.load(std::memory_order_relaxed), known ? std::max<uint64_t>(limit.rlim_cur / 4, 8) : UINT64_MAX);
}
}  // namespace

SharedSpillFile* SpillDirectory::Shared() const {
  // A process that may not write long files would be killed for a write far behind the start of one.
  rlimit longest;
  if (::getrlimit(RLIMIT_FSIZE, &longest) != 0 || longest.rlim_cur != RLIM_INFINITY) return nullptr;
  return shared_.get();
}

SharedSpillFile::SharedSpillFile(const SpillDirectory& directory) : fd_(directory.Create()), region_bytes_(TestSpillLimits().region_bytes), epoch_(CurrentForkEpoch()) {}
SharedSpillFile::~SharedSpillFile() { ::close(fd_); }

SharedSpillFile::Regions::Place SharedSpillFile::Regions::At(uint64_t offset) {
  const auto bytes = file_.region_bytes_, index = offset / bytes, within = offset % bytes;
  std::lock_guard lock(mutex_);
  if (numbers_.size() <= index) {
    numbers_.reserve(index + 1);
    std::lock_guard all(file_.mutex_);
    while (numbers_.size() <= index) {
      // The first free one, so that the file stays short. There is room for its number already, so none gets lost if there is no memory.
      const auto at = static_cast<size_t>(std::ranges::find(file_.taken_, false) - file_.taken_.begin());
      if (at == file_.taken_.size()) file_.taken_.push_back(true);
      else file_.taken_[at] = true;
      numbers_.push_back(static_cast<uint32_t>(at));
    }
  }
  return {numbers_[index] * bytes + within, bytes - within};
}

void SharedSpillFile::Regions::KeepFirst(uint64_t bytes) {
  if (file_.epoch_ != CurrentForkEpoch()) return;
  std::lock_guard lock(mutex_);
  const auto keep = bytes / file_.region_bytes_ + (bytes % file_.region_bytes_ != 0);
  if (numbers_.size() <= keep) return;
  std::lock_guard all(file_.mutex_);
  for (; numbers_.size() > keep; numbers_.pop_back()) file_.taken_[numbers_.back()] = false;
  const auto before = file_.taken_.size();
  while (!file_.taken_.empty() && !file_.taken_.back()) file_.taken_.pop_back();
  // If that fails, the space comes back later, or others write over it.
  if (file_.taken_.size() != before) (void)!::ftruncate(file_.fd_, static_cast<off_t>(file_.taken_.size() * file_.region_bytes_));
}
#endif

SpillLimits& TestSpillLimits() {
  static SpillLimits limits;
  return limits;
}

SpillFile::SpillFile(std::shared_ptr<MemoryLedger> ledger) : SpillFile(std::move(ledger), nullptr) {}
SpillFile::SpillFile(std::shared_ptr<MemoryLedger> ledger, bool* full) : ledger_(std::move(ledger)), profile_(ProfileScope::Current()) {
  const auto& directory = *ledger_->spill;
#if defined(_WIN32)
  fd_ = directory.Create(full);
#else
  auto* const shared = directory.Shared();
  // It counts before it is there, so that several threads at once do not make too many.
  bool crowded = own_files.fetch_add(1, std::memory_order_relaxed) >= MostOwnFiles() && shared;
  if (!crowded) {
    try {
      fd_ = directory.Create(full, shared ? &crowded : nullptr);
    } catch (...) {
      own_files.fetch_sub(1, std::memory_order_relaxed);
      throw;
    }
    if (!crowded) return;
  }
  own_files.fetch_sub(1, std::memory_order_relaxed);
  regions_ = std::make_unique<SharedSpillFile::Regions>(*shared);
  fd_ = shared->fd();
#endif
}
std::optional<SpillFile> SpillFile::TryCreate(const std::shared_ptr<MemoryLedger>& ledger) {
  bool full = false;
  try {
    return SpillFile(ledger, &full);
  } catch (const EngineError&) {
    if (!full) throw;
    return {};
  }
}
SpillFile::SpillFile(SpillFile&& other) noexcept
    : ledger_(std::move(other.ledger_)), fd_(std::exchange(other.fd_, -1)),
#if !defined(_WIN32)
      regions_(std::move(other.regions_)),
#endif
      profile_(other.profile_),
      size_(std::exchange(other.size_, 0)), rows_(std::exchange(other.rows_, 0)), failure_(std::move(other.failure_)) {}
SpillFile& SpillFile::operator=(SpillFile&& other) noexcept {
  if (this == &other) return *this;
  Discard();
  ledger_ = std::move(other.ledger_);
  fd_ = std::exchange(other.fd_, -1);
#if !defined(_WIN32)
  regions_ = std::move(other.regions_);
#endif
  profile_ = other.profile_;
  size_ = std::exchange(other.size_, 0);
  rows_ = std::exchange(other.rows_, 0);
  failure_ = std::move(other.failure_);
  return *this;
}
SpillFile::~SpillFile() { Discard(); }
void SpillFile::Discard() noexcept {
  if (fd_ >= 0) {
#if defined(_WIN32)
    CloseHandle(Native(std::exchange(fd_, -1)));
#else
    const int fd = std::exchange(fd_, -1);
    if (regions_) regions_.reset();
    else close(fd), own_files.fetch_sub(1, std::memory_order_relaxed);
#endif
    ledger_->ReleaseSpill(std::exchange(size_, 0), profile_);
    rows_ = 0;
  }
}

void SpillFile::Truncate(uint64_t size, uint64_t rows) {
  if (fd_ < 0 || size >= size_) return;
#if defined(_WIN32)
  FILE_END_OF_FILE_INFO end;
  end.EndOfFile.QuadPart = static_cast<LONGLONG>(size);
  if (!SetFileInformationByHandle(Native(fd_), FileEndOfFileInfo, &end, sizeof(end))) WinError("truncate");
#else
  if (regions_) regions_->KeepFirst(size);
  else if (ftruncate(fd_, size) < 0) IoError("truncate");
#endif
  ledger_->ReleaseSpill(size_ - size, profile_);
  size_ = size;
  rows_ = rows;
}

void SpillFile::Append(std::span<const std::byte> bytes) {
  if (bytes.empty()) return;
  no_room_ = true;
  ledger_->ReserveSpill(bytes.size(), optional_);
  no_room_ = false;
  size_ += WriteAt(size_, bytes, [&](bool full) { no_room_ = full; }, [&](uint64_t written) { size_ += written; });
}

uint64_t SpillFile::AppendShared(std::span<const std::byte> bytes, uint64_t rows) {
  ledger_->ReserveSpill(bytes.size(), false);
  std::atomic_ref size(size_);
  const auto offset = size.fetch_add(bytes.size(), std::memory_order_relaxed);
  // The file gives back what its size says.
  WriteAt(offset, bytes, [](bool) {}, [&](uint64_t written) { size.fetch_sub(bytes.size() - written, std::memory_order_relaxed); });
  std::atomic_ref(rows_).fetch_add(rows, std::memory_order_relaxed);
  return offset;
}

// Writes bytes whose place on the disk is reserved. If that fails, it says whether the disk is full and how many are written.
template <class Full, class Failed>
uint64_t SpillFile::WriteAt(uint64_t offset, std::span<const std::byte> bytes, const Full& full, const Failed& failed) {
  ProfileScope io(profile_, nullptr, ProfilePhase::Spill);
  const auto reserved = bytes.size();
  while (!bytes.empty()) {
#if defined(_WIN32)
    DWORD n = 0;
    if (!win32::TransferAt(true, Native(fd_), offset, const_cast<std::byte*>(bytes.data()),
                           win32::Chunk(bytes.size()), &n) || !n) {
      const auto error = GetLastError();
      ledger_->FinishWrite(reserved, reserved - bytes.size(), profile_);
      failed(reserved - bytes.size());
      full(IsFull(error));
      WinError("write", error);
    }
#else
    SharedSpillFile::Regions::Place place{offset, bytes.size()};
    if (regions_) try {
      place = regions_->At(offset);
    } catch (...) {
      ledger_->FinishWrite(reserved, reserved - bytes.size(), profile_);
      failed(reserved - bytes.size());
      throw;
    }
    const auto [at, most] = place;
    const auto n = pwrite(fd_, bytes.data(), std::min<uint64_t>(bytes.size(), most), off_t(at));
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) {
      const auto error = errno;
      ledger_->FinishWrite(reserved, reserved - bytes.size(), profile_);
      failed(reserved - bytes.size());
      full(n < 0 && IsFull(error));
      errno = error;
      IoError("write");
    }
#endif
    offset += n;
    bytes = bytes.subspan(n);
  }
  ledger_->FinishWrite(reserved, reserved, profile_);
  return reserved;
}

void SpillFile::Read(uint64_t offset, std::span<std::byte> bytes) const {
  ProfileScope io(profile_, nullptr, ProfilePhase::Spill);
  const auto requested = bytes.size();
  if (offset > size_ || bytes.size() > size_ - offset)
    throw EngineError(ErrorCode::IO, "truncated spill frame");
  while (!bytes.empty()) {
#if defined(_WIN32)
    DWORD n = 0;
    const bool ok = win32::TransferAt(false, Native(fd_), offset, bytes.data(), win32::Chunk(bytes.size()), &n);
    if (!ok || !n) {
      const auto error = GetLastError();
      if (profile_) ProfileSlot::Add(profile_->op.spill_bytes_read, requested - bytes.size());
      if (!ok) WinError("read", error);
      throw EngineError(ErrorCode::IO, "truncated spill file");
    }
#else
    const auto [at, most] = regions_ ? regions_->At(offset) : SharedSpillFile::Regions::Place{offset, bytes.size()};
    const auto n = pread(fd_, bytes.data(), std::min<uint64_t>(bytes.size(), most), off_t(at));
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) {
      if (profile_) ProfileSlot::Add(profile_->op.spill_bytes_read, requested - bytes.size());
      if (n < 0) IoError("read");
      throw EngineError(ErrorCode::IO, "truncated spill file");
    }
#endif
    offset += n;
    bytes = bytes.subspan(n);
  }
  if (profile_) ProfileSlot::Add(profile_->op.spill_bytes_read, requested);
}

void SpillWriter::Write(SpillFile& file, const Batch& batch, const std::shared_ptr<QueryBudget>& budget) try {
  if (file.failure_) std::rethrow_exception(file.failure_);
  WriteFrame(file, batch, budget);
} catch (...) {
  file.Discard();
  file.failure_ = std::current_exception();
  throw;
}

bool SpillWriter::TryWrite(SpillFile& file, const Batch& batch, const std::shared_ptr<QueryBudget>& budget) {
  const auto size = file.size_, rows = file.rows_;
  file.no_room_ = false;
  file.optional_ = true;
  try {
    WriteFrame(file, batch, budget);
    file.optional_ = false;
    return true;
  } catch (const EngineError&) {
    file.optional_ = false;
    file.Truncate(size, rows);
    if (!file.no_room_) throw;
    return false;
  }
}

namespace {
// Calls `put` with the bytes of each field of a frame, one after the other. The checksum comes after them.
template <class Put>
void EachField(const Batch& batch, const std::shared_ptr<QueryBudget>& budget, Put& put) {
  auto word = [&](uint64_t value) { put(std::as_bytes(std::span(&value, 1))); };
  const auto rows = batch.num_rows();
  word(magic);
  word(rows);
  word(Columns(batch).size());
  auto buffer = [&](std::span<const std::byte> bytes) { word(bytes.size()); put(bytes); };
  auto bitmap = [&](const Buffer& source, uint64_t offset, uint64_t rows) {
    const std::size_t n = CheckedSize(rows / 8 + (rows % 8 != 0));
    if (!source.size() || !n) { word(0); return; }
    auto bytes = std::span(source.data(), source.size()).subspan(offset / 8);
    const auto shift = offset % 8;
    if (!shift) { buffer(bytes.first(n)); return; }
    auto packed = MutableBuffer::Allocate(budget, n);
    for (size_t i = 0; i < n; ++i) {
      unsigned value = std::to_integer<unsigned>(bytes[i]) >> shift;
      if (i + 1 < bytes.size()) value |= std::to_integer<unsigned>(bytes[i+1]) << (8-shift);
      packed.data()[i] = std::byte(value);
    }
    buffer({packed.data(), n});
  };
  auto write = [&](auto& self, const Column& column, const Type& type, uint64_t skip, uint64_t rows) -> void {
    if (Dictionary(column))
      throw EngineError(ErrorCode::Internal, "private dictionary keys cannot be spilled");
    const auto offset = column.offset + skip;
    word(column.value_width);
    bitmap(column.validity, offset, rows);
    const auto values = std::span(column.values.data(), column.values.size());
    if (type.id() == TypeId::kStruct) {
      for (size_t i = 0; i < type.fields().size(); ++i)
        self(self, column.children->columns[i], type.fields()[i].type, offset, rows);
    } else if (type.has_byte_offsets() || type.has_list_offsets()) {
      const auto first = rows ? StringOffset(column, offset) : 0;
      const auto last = rows ? StringOffset(column, offset + rows) : 0;
      const auto width = type.offset_width();
      const auto bytes = CheckedSize(rows+1, width);
      if (!first && rows) {
        buffer(std::span(column.offsets.data(), column.offsets.size()).subspan(offset * width, bytes));
      } else {
        auto offsets = MutableBuffer::Allocate(budget, bytes);
        auto rebase = [&]<class Offset>() {
          auto* data = reinterpret_cast<Offset*>(offsets.data());
          for (size_t i = 0; i <= rows; ++i) data[i] = rows ? StringOffset(column, offset+i) - first : 0;
        };
        if (width == 8) rebase.template operator()<int64_t>();
        else rebase.template operator()<int32_t>();
        buffer({offsets.data(), bytes});
      }
      if (type.has_list_offsets()) {
        word(last-first);
        self(self, column.children->columns.front(), type.fields().front().type, first, last-first);
      } else buffer(values.subspan(first, last-first));
    } else if (type == Type::Boolean) {
      bitmap(column.values, offset, rows);
    } else {
      const auto width = column.value_width ? column.value_width : ValueBitWidth(type)/8;
      buffer(values.subspan(offset * width, rows * width));
    }
  };
  for (size_t c = 0; c < Columns(batch).size(); ++c)
    write(write, Columns(batch)[c], batch.schema().fields[c].type, 0, rows);
}

void HasWritten(const SpillFile& file, const std::shared_ptr<QueryBudget>& budget) {
  if (file.keeps_others) return;
  // Not before: there may be no room for a frame that the query can do without.
  if (auto& on_disk = budget->state()->on_disk; !on_disk.load(std::memory_order_relaxed)) on_disk.store(true, std::memory_order_relaxed);
}
}  // namespace

void SpillWriter::WriteFrame(SpillFile& file, const Batch& batch, const std::shared_ptr<QueryBudget>& budget) {
  FrameHash hash;
  // Collects what is too short for a write of its own. A query writes to free memory, so this must not fail if other
  // steps have taken all of it. Then a few bytes on the stack do.
  std::array<std::byte, 512> few;
  MutableBuffer more;
  std::span<std::byte> staging = few;
  try {
    more = MutableBuffer::Allocate(budget, std::min<uint64_t>(16 * 1024, budget->state()->limit / 32 + 1));
    staging = {more.data(), more.size()};
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
  }
  size_t used = 0;
  auto flush = [&] {
    file.Append({staging.data(), used});
    used = 0;
  };
  auto put = [&](std::span<const std::byte> bytes) {
    hash.AddField(bytes);
    if (bytes.empty()) return;
    if (bytes.size() > staging.size() - used) flush();
    if (bytes.size() >= staging.size()) file.Append(bytes);
    else {
      std::memcpy(staging.data() + used, bytes.data(), bytes.size());
      used += bytes.size();
    }
  };
  EachField(batch, budget, put);
  const auto checksum = hash.value;
  put(std::as_bytes(std::span(&checksum, 1)));
  flush();
  file.rows_ += batch.num_rows();
  HasWritten(file, budget);
}

std::span<const std::byte> SpillWriter::Encode(const Batch& batch, const std::shared_ptr<QueryBudget>& budget, MutableBuffer& into) {
  uint64_t size = sizeof(uint64_t);
  auto count = [&](std::span<const std::byte> bytes) {
    if (bytes.size() > std::numeric_limits<uint64_t>::max() - size)
      throw EngineError(ErrorCode::ResourceLimit, "spill frame exceeds size limit");
    size += bytes.size();
  };
  EachField(batch, budget, count);
  const std::size_t exact = CheckedSize(size);
  if (into.size() < exact) {
    into = {};
    // The next frames are about as long.
    const std::size_t extra = exact / 16;
    const std::size_t grown = exact <= std::numeric_limits<std::size_t>::max() - extra ? exact + extra : exact;
    into = MutableBuffer::Allocate(budget, grown);
  }
  FrameHash hash;
  auto* to = into.data();
  auto put = [&](std::span<const std::byte> bytes) {
    hash.AddField(bytes);
    if (!bytes.empty()) std::memcpy(to, bytes.data(), bytes.size());
    to += bytes.size();
  };
  EachField(batch, budget, put);
  std::memcpy(to, &hash.value, sizeof(hash.value));
  return {into.data(), exact};
}

uint64_t SpillWriter::WriteEncoded(SpillFile& file, std::span<const std::byte> frame, uint64_t rows, const std::shared_ptr<QueryBudget>& budget) {
  const auto offset = file.AppendShared(frame, rows);
  HasWritten(file, budget);
  return offset;
}

// One staged read can hold several small frames; consecutive frames share it.
struct SpillReader::Staging {
  Staging(const SpillFile& file, uint64_t offset, const std::shared_ptr<QueryBudget>& budget, bool more)
      : more(more), capacity(std::min<uint64_t>({16 * 1024, file.size() - offset, budget->state()->limit / 32 + 1})),
        bytes(MutableBuffer::Allocate(budget, capacity)), buffered_end(offset) {}
  bool more;  // Whether the frames after this one are wanted, too.
  uint64_t capacity;
  MutableBuffer bytes;
  uint64_t buffered_end;
  size_t buffered_size = 0;
};

std::optional<Batch> SpillReader::Next(const SpillFile& file, const Schema& schema,
                                       const std::shared_ptr<QueryBudget>& budget) {
  if (offset_ == file.size()) return {};
  Staging staging(file, offset_, budget, false);
  const auto begin = offset_;
  try {
    return Read(file, schema, budget, staging);
  } catch (...) {
    offset_ = begin;  // The caller can try again once there is memory.
    throw;
  }
}

void SpillReader::Next(const SpillFile& file, const Schema& schema, const std::shared_ptr<QueryBudget>& budget,
                       uint64_t target, std::pmr::vector<Batch>& frames) {
  if (offset_ == file.size()) return;
  Staging staging(file, offset_, budget, true);
  const auto begin = offset_;
  const auto first = frames.size();
  while (offset_ != file.size() && (frames.size() == first || offset_ - begin < target)) {
    const auto frame_begin = offset_;
    try {
      frames.push_back(*Read(file, schema, budget, staging));
    } catch (const EngineError& error) {
      offset_ = frame_begin;
      if (error.code() != ErrorCode::ResourceLimit || frames.size() == first) throw;
      return;
    }
  }
}

std::optional<Batch> SpillReader::Read(const SpillFile& file, const Schema& schema,
                                       const std::shared_ptr<QueryBudget>& budget, Staging& stage) {
  if (offset_ == file.size()) return {};
  FrameHash hash;
  const auto capacity = stage.capacity;
  auto& staging = stage.bytes;
  auto& buffered_end = stage.buffered_end;
  auto& buffered_size = stage.buffered_size;
  auto take = [&](std::span<std::byte> bytes, bool ahead = true) {
    if (bytes.empty()) return;
    if (bytes.size() > file.size() - offset_) throw EngineError(ErrorCode::IO, "truncated spill frame");
    // What is staged first, and only the rest from the file.
    for (auto rest = bytes; !rest.empty();) {
      if (const auto staged = std::min<uint64_t>(rest.size(), buffered_end - offset_)) {
        std::memcpy(rest.data(), staging.data() + buffered_size - (buffered_end - offset_), staged);
        rest = rest.subspan(staged);
        offset_ += staged;
      } else if (ahead && rest.size() < capacity) {
        buffered_size = std::min<uint64_t>(capacity, file.size() - offset_);
        file.Read(offset_, {staging.data(), buffered_size});
        buffered_end = offset_ + buffered_size;
      } else {
        file.Read(offset_, rest);
        offset_ += rest.size();
        buffered_size = 0;
        buffered_end = offset_;
        rest = {};
      }
    }
    hash.AddField(bytes);
  };
  auto word = [&](bool ahead = true) {
    uint64_t value;
    take(std::as_writable_bytes(std::span(&value, 1)), ahead);
    return value;
  };
  if (word() != magic) throw EngineError(ErrorCode::IO, "invalid spill frame");
  const auto rows = word();
  if (word() != schema.fields.size()) throw EngineError(ErrorCode::IO, "invalid spill column count");
  auto buffer = [&] {
    const auto size = word();
    if (size > file.size() - offset_) throw EngineError(ErrorCode::IO, "truncated spill buffer");
    if (!size) return Buffer{};
    const std::size_t bytes = CheckedSize(size);
    auto data = MutableBuffer::Allocate(budget, bytes);
    take({data.data(), bytes});
    return std::move(data).Freeze();
  };
  BudgetResource resource(budget);
  std::pmr::vector<Column> columns(&resource);
  columns.reserve(schema.fields.size());
  auto read = [&](auto& self, const Field& field, uint64_t length) -> Column {
    Column column;
    const auto width = word();
    if (width && (field.type.id() != TypeId::Decimal128 || (width != 4 && width != 8)))
      throw EngineError(ErrorCode::IO, "invalid spill value width");
    column.value_width = width;
    column.validity = buffer();
    if (field.type.has_byte_offsets() || field.type.has_list_offsets()) {
      column.offset_width = field.type.offset_width();
      column.offsets = buffer();
    }
    if (field.type.is_nested()) {
      const auto child_length = field.type.has_list_offsets() ? word() : length;
      column.children = NestedColumns::Make(budget, field.type, child_length, [&](size_t i) {
        return self(self, field.type.fields()[i], child_length);
      });
    } else column.values = buffer();
    return column;
  };
  for (const auto& field : schema.fields) columns.push_back(read(read, field, rows));
  const auto checksum = hash.value;
  // The last word of the frame.
  if (word(stage.more) != checksum) throw EngineError(ErrorCode::IO, "spill checksum mismatch");
  return MakeSinkBatch(budget, schema, rows, columns);
}
}  // namespace quixote::detail
