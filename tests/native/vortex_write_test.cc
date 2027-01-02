// SPDX-License-Identifier: MIT
// WriteVortex publishes a complete file or nothing, charges the batch in flight
// to the writing query, and never lets a later scan see a replaced file's footer.
#include "quixote/cancel_token.h"
#include "quixote/vortex.h"
#include "batch.h"
#include "memory.h"
#include "vortex/file_sink.h"
#include "vortex/publish.h"
#include "vortex/write.h"
#ifdef QUIXOTE_TEST_PARQUET
#include "quixote/parquet.h"
#endif
#include "run_test.h"
#include "runtime_factory.h"
#include "vortex_fixture.h"
#include <algorithm>
#include <fstream>
#include <iostream>
#include <iterator>
#include <latch>
#include <optional>
#include <span>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#if defined(__APPLE__)
#include <dlfcn.h>
#else
#include <sys/syscall.h>
#endif
#include <thread>
#include <utility>
#include <atomic>
#include <cerrno>
#include <condition_variable>
#include <mutex>

// Stands in for the one of the system, as if there were no hard links.
static bool no_hard_links = false;
static std::atomic<int> refused_links{0};
extern "C" int linkat(int a, const char* from, int b, const char* to, int flags) {
  if (no_hard_links) return ++refused_links, errno = EPERM, -1;
#if defined(__APPLE__)
  return reinterpret_cast<decltype(&linkat)>(dlsym(RTLD_NEXT, "linkat"))(a, from, b, to, flags);
#else
  return static_cast<int>(syscall(SYS_linkat, a, from, b, to, flags));
#endif
}

namespace {
using namespace quixote;
using namespace vortex_test;

std::string FileBytes(const std::string& path) {
  std::ifstream input(path, std::ios::binary);
  return {std::istreambuf_iterator<char>(input), {}};
}

bool OnlyFile(const TempDir& dir, const std::string& name) {
  std::size_t count = 0;
  bool found = false;
  for (const auto& entry : std::filesystem::directory_iterator(dir.path())) {
    ++count;
    found |= entry.path().filename() == name;
  }
  return (name.empty() && count == 0) || (found && count == 1);
}

void RoundTripThroughQuery(const Session& s) {
  TempDir dir;
  const auto path = dir.File("round.vortex");
  const auto id = Col("id");
  const auto source = Ids(s, 3001).Select({
      id,
      NullEveryTenth(id.Cast(Type::Int32), Type::Int32).Alias("i32"),
      NullEveryTenth(id.Cast(Type::Float64).Divide(Lit(8.0)), Type::Float64).Alias("f64"),
      NullEveryTenth(id.Cast(Type::Utf8), Type::Utf8).Alias("text"),
      NullEveryTenth(id.Modulo(Lit(int64_t{2})).Equal(Lit(int64_t{0})), Type::Boolean).Alias("even"),
      NullEveryTenth(Day(id), Type::Date32).Alias("day"),
      NullEveryTenth(id.Cast(Type::Decimal128(12, 3)), Type::Decimal128(12, 3)).Alias("amount"),
  });
  WriteVortex(source, path);
  CHECK(OnlyFile(dir, "round.vortex"));
  const auto read = ScanVortex(s, path);
  CHECK(read.schema().fields.size() == 7);
  CHECK(SameRows(read, source));
  CHECK(Int64s(read.Collect(), 0).back() == Cell{3000});
}

void ExistingTargetWithoutOverwriteFails(const Session& s) {
  TempDir dir;
  const auto path = dir.File("exists.vortex");
  WriteVortex(Ids(s, 10), path);
  const auto before = FileBytes(path);
  ExpectThrows([&] { WriteVortex(Ids(s, 20), path); }, ErrorCode::IO, "already exists");
  CHECK(FileBytes(path) == before);
  CHECK(OnlyFile(dir, "exists.vortex"));
}

void OverwriteThenRescanSeesNewFile(const Session& s) {
  TempDir dir;
  const auto path = dir.File("replace.vortex");
  WriteVortex(Ids(s, 4).Select({Col("id").Alias("a")}), path);
  const auto first = ScanVortex(s, path);
  CHECK(first.schema().fields.size() == 1 && first.schema().fields[0].name == "a");
  CHECK(Int64s(first.Collect(), 0) == (std::vector<Cell>{0, 1, 2, 3}));
  WriteVortex(Ids(s, 2, 7).Select({Col("id").Cast(Type::Utf8).Alias("b")}), path, {.overwrite = true});
  const auto second = ScanVortex(s, path);
  CHECK(second.schema().fields.size() == 1 && second.schema().fields[0].name == "b");
  CHECK(second.schema().fields[0].type == Type::Utf8);
  CHECK(Strings(second.Collect(), 0) == (std::vector<std::optional<std::string>>{"7", "8"}));
}

// A file rewritten in place, same size, with its old modification time put
// back, must not be read with the previous file's footer.
void InPlaceRewriteWithRestoredMtime(const Session& s) {
  TempDir dir;
  const auto path = dir.File("inplace.vortex"), other = dir.File("other.vortex");
  WriteVortex(Ids(s, 4).Select({Col("id").Alias("a")}), path);
  WriteVortex(Ids(s, 4).Select({Col("id").Alias("b")}), other);
  CHECK(std::filesystem::file_size(path) == std::filesystem::file_size(other));
  CHECK(ScanVortex(s, path).schema().fields[0].name == "a");
  const auto modified = std::filesystem::last_write_time(path);
  const auto replacement = FileBytes(other);
  {
    std::ofstream output(path, std::ios::binary | std::ios::in | std::ios::out);
    output.write(replacement.data(), static_cast<std::streamsize>(replacement.size()));
  }
  std::filesystem::last_write_time(path, modified);
  const auto rescanned = ScanVortex(s, path);
  CHECK(rescanned.schema().fields[0].name == "b");
  CHECK(Int64s(rescanned.Collect(), 0) == (std::vector<Cell>{0, 1, 2, 3}));
}

// Vortex exports string leaves of nested columns as views, which the Arrow
// import does not yet convert below the top level. The writer refuses them
// rather than write files a scan cannot read; numeric nested columns work.
void NestedColumns(const Session& s) {
  TempDir dir;
  const auto numeric = dir.File("numeric.vortex");
  const auto pairs = Ids(s, 5).Select({Col("id"),
      StructPack({{"x", Col("id")}, {"y", Col("id").Multiply(Lit(int64_t{2}))}}).Alias("pair")});
  WriteVortex(pairs, numeric);
  const auto read = ScanVortex(s, numeric);
  CHECK(read.schema().fields[1].type == pairs.schema().fields[1].type);
  const auto flat = read.Select({Col("pair").StructField("x").Alias("x"), Col("pair").StructField("y").Alias("y")}).Collect();
  CHECK(Int64s(flat, 0) == (std::vector<Cell>{0, 1, 2, 3, 4}));
  CHECK(Int64s(flat, 1) == (std::vector<Cell>{0, 2, 4, 6, 8}));
  const auto text = Ids(s, 5).Select({StructPack({{"key", Col("id").Cast(Type::Utf8)}}).Alias("named")});
  ExpectThrows([&] { WriteVortex(text, dir.File("text.vortex")); }, ErrorCode::NotImplemented, "column named");
  CHECK(!std::filesystem::exists(dir.File("text.vortex")));
}

void FailureLeavesNoFile(const Session& s) {
  TempDir dir;
  const auto path = dir.File("failed.vortex");
  const auto id = Col("id");
  // Row 150000 holds text that cannot be cast back to an integer.
  const auto text = IfElse(id.Equal(Lit(int64_t{150000})), LitUtf8("not a number"), id.Cast(Type::Utf8));
  const auto failing = Ids(s, 200000).Select({id, text.Cast(Type::Int64).Alias("parsed")});
  bool threw = false;
  try {
    WriteVortex(failing, path);
  } catch (const EngineError& e) {
    threw = e.code() != ErrorCode::IO;  // The query's own error, not a Vortex one.
  }
  CHECK(threw);
  CHECK(OnlyFile(dir, ""));
}

// Produces one batch, then blocks until the query cancels it.
class PausingSource final : public BatchSource {
 public:
  explicit PausingSource(Table first) : first_(std::move(first)) {}
  const Schema& schema() const override { return first_.schema(); }
  std::optional<Batch> Next() override {
    std::unique_lock lock(mutex_);
    if (calls_++ == 0) return first_.batches()[0];
    paused_ = true;
    changed_.notify_all();
    changed_.wait(lock, [&] { return released_; });
    throw EngineError(ErrorCode::Cancelled, "source cancelled");
  }
  void RequestCancel() noexcept override {
    std::lock_guard lock(mutex_);
    released_ = true;
    changed_.notify_all();
  }
  void WaitPaused() {
    std::unique_lock lock(mutex_);
    changed_.wait(lock, [&] { return paused_; });
  }

 private:
  Table first_;
  std::mutex mutex_;
  std::condition_variable changed_;
  int calls_ = 0;
  bool paused_ = false, released_ = false;
};

// Vortex drops what a file holds that is not finished in one of its tasks. It runs these only while a thread is in one of
// its calls, and there may be no other one for a long time.
void AbortFreesTheBatches() {
  constexpr uint64_t kRows = 100'000;
  const TempDir dir;
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  const auto vortex = detail::vortex::SharedSession({});
  const auto ledger = std::make_shared<detail::MemoryLedger>();
  const auto budget = std::make_shared<detail::QueryBudget>(ledger, 64 << 20);
  for (const int batches : {0, 1, 2, 7}) {
    for (int attempt = 0; attempt < 5; ++attempt) {
      detail::vortex::FileSink sink(*vortex, dir.File("aborted.vortex"), schema);
      for (int i = 0; i < batches; ++i) {
        auto values = detail::MutableBuffer::Allocate(budget, kRows * sizeof(int64_t));
        std::ranges::generate(std::span(reinterpret_cast<int64_t*>(values.data()), kRows), [n = static_cast<uint64_t>(i)]() mutable { return static_cast<int64_t>(n = n * 7919 + 1); });
        const std::vector<detail::Column> columns{{std::move(values).Freeze()}};
        sink.Push(detail::MakeBatch(budget, schema, kRows, columns));
      }
      sink.Abort();
      const auto stats = ledger->stats();
      CHECK(stats.working_live_bytes == 0 && stats.held_bytes == 0);
    }
  }
}

void PerWriteCancelSource() {
  TempDir dir;
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 32 << 20);
  const auto data = Ids(session, 1000).Collect();

  // Pre-cancelled token on an open session fails before creating any file.
  {
    CancelSource pre;
    pre.Cancel();
    const auto path = dir.File("pre_cancelled.vortex");
    ExpectThrows([&] { WriteVortex(session.FromTable(data), path, {}, {.cancel = pre.token()}); },
                 ErrorCode::Cancelled);
    CHECK(OnlyFile(dir, ""));
  }

  // Cancelling a paused write through its own CancelSource leaves no file and keeps the session usable.
  {
    CancelSource write_cancel;
    const auto path = dir.File("live_cancelled.vortex");
    auto source = std::make_shared<PausingSource>(data);
    bool cancelled = false;
    std::thread writer([&] {
      try {
        WriteVortex(session.FromSource(source), path, {}, {.cancel = write_cancel.token()});
      } catch (const EngineError& e) {
        cancelled = e.code() == ErrorCode::Cancelled;
      }
    });
    source->WaitPaused();
    write_cancel.Cancel();
    writer.join();
    CHECK(cancelled);
    CHECK(OnlyFile(dir, ""));
    CHECK(session.Sql("SELECT 1").Collect().num_rows() == 1);
  }

  // Cancelling an overwrite through a per-write CancelSource preserves the existing file.
  {
    const auto path = dir.File("keep_original.vortex");
    WriteVortex(Ids(session, 50), path);
    const auto original = FileBytes(path);
    CancelSource overwrite_cancel;
    auto source = std::make_shared<PausingSource>(data);
    bool cancelled = false;
    std::thread writer([&] {
      try {
        WriteVortex(session.FromSource(source), path, {.overwrite = true}, {.cancel = overwrite_cancel.token()});
      } catch (const EngineError& e) {
        cancelled = e.code() == ErrorCode::Cancelled;
      }
    });
    source->WaitPaused();
    overwrite_cancel.Cancel();
    writer.join();
    CHECK(cancelled);
    CHECK(OnlyFile(dir, "keep_original.vortex"));
    CHECK(FileBytes(path) == original);
  }

  // Closed session takes precedence over a pre-cancelled token.
  {
    Session closed_session(runtime, 32 << 20);
    auto q = Ids(closed_session, 10);
    closed_session.Close();
    CancelSource pre;
    pre.Cancel();
    ExpectThrows([&] { WriteVortex(q, dir.File("closed.vortex"), {}, {.cancel = pre.token()}); },
                 ErrorCode::Invalid);
    CHECK(OnlyFile(dir, "keep_original.vortex"));
  }
  CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
}

void CancelLeavesNoFile() {
  TempDir dir;
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 32 << 20);
  const auto path = dir.File("cancelled.vortex");
  auto source = std::make_shared<PausingSource>(Ids(session, 1000).Collect());
  bool cancelled = false;
  std::thread writer([&] {
    try {
      WriteVortex(session.FromSource(source), path);
    } catch (const EngineError& e) {
      cancelled = e.code() == ErrorCode::Cancelled;
    }
  });
  source->WaitPaused();
  session.Cancel();
  writer.join();
  CHECK(cancelled);
  CHECK(OnlyFile(dir, ""));
  CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
}

// After its three rows, the LIMIT needs no more from the source, but the read that has begun can still fail. The new
// file must wait for it: a write that reports an error has not replaced the old one.
void WaitsForAReadAfterALimit() {
  struct Late final : BatchSource {
    Late(Table t, bool f) : table(std::move(t)), fails(f) {}
    const Schema& schema() const override { return table.schema(); }
    std::optional<Batch> Next() override {
      if (!std::exchange(given, true)) return table.batches()[0];
      began.count_down(); may_end.wait();
      if (fails) throw EngineError(ErrorCode::IO, "a later row");
      return {};
    }
    void RequestCancel() noexcept override {}
    const Table table;
    const bool fails;
    bool given = false;
    std::latch began{1}, may_end{1};
  };
  // Hands on the first rows once the source is at its second read. After the LIMIT there would be none.
  struct Pass final : FunctionEvaluator {
    explicit Pass(Late& l) : late(l) {}
    Batch Evaluate(const Batch& arguments) override { late.began.wait(); return arguments; }
    void RequestCancel() noexcept override {}
    Late& late;
  };
  TempDir dir;
  const auto path = dir.File("late.vortex"), other = dir.File("other.vortex");
  for (const bool fails : {false, true}) {
    auto runtime = MakeTestRuntime({4, 2, 256 << 20});
    Session session(runtime, 32 << 20);
    std::ofstream(path) << "original";
    const auto late = std::make_shared<Late>(Ids(session, 5).Collect(), fails);
    session.RegisterFunction("acme_pass", {{Type::Int64}, Type::Int64, [&](const CallRequest&) { return std::make_shared<Pass>(*late); }});
    std::optional<ErrorCode> error;
    std::thread writer([&] {
      try { WriteVortex(session.Sql("SELECT acme_pass(id) AS id FROM s LIMIT 3", {{"s", session.FromSource(late)}}), path, {.overwrite = true}); }
      catch (const EngineError& e) { error = e.code(); }
    });
    late->began.wait();
    // A writer that did not wait would replace the file while the same threads write these.
    for (int i = 0; i < 50; ++i) WriteVortex(Ids(session, 3), other, {.overwrite = true});
    const bool kept = FileBytes(path) == "original";
    late->may_end.count_down();
    writer.join();
    CHECK(kept && error == (fails ? std::optional(ErrorCode::IO) : std::nullopt));
    if (fails) CHECK(FileBytes(path) == "original");
    else CHECK(Int64s(ScanVortex(session, path).Collect(), 0) == (std::vector<Cell>{0, 1, 2}));
  }
}

// Cancelling at different points of an overwrite either leaves the original
// file untouched (when the write reports an error) or publishes all rows.
void CancelledOverwriteKeepsOriginal() {
  TempDir dir;
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  const auto path = dir.File("keep.vortex");
  {
    Session setup(runtime, 32 << 20);
    WriteVortex(Ids(setup, 1, 7), path);
  }
  const auto original = FileBytes(path);
  int failures = 0;
  for (int attempt = 0; attempt < 20; ++attempt) {
    Session session(runtime, 32 << 20);
    std::atomic<bool> done{false};
    std::thread canceller([&] {
      for (;;) {
        bool temporary = false;
        for (const auto& entry : std::filesystem::directory_iterator(dir.path()))
          temporary |= entry.path().filename().string().starts_with("keep.vortex.quixote-");
        if (temporary || done) break;
      }
      for (volatile int spin = 0; spin < attempt * 20000; ++spin) {}
      session.Cancel();
    });
    bool threw = false;
    try {
      WriteVortex(Ids(session, 200000), path, {.overwrite = true});
    } catch (const EngineError&) {
      threw = true;
    }
    done = true;
    canceller.join();
    if (threw) {
      ++failures;
      CHECK(FileBytes(path) == original);
    } else {
      CHECK(CountRows(ScanVortex(session, path)) == 200000);
      Session restore(runtime, 32 << 20);
      WriteVortex(Ids(restore, 1, 7), path, {.overwrite = true});
      CHECK(FileBytes(path) == original);
    }
  }
  CHECK(failures > 0);

  // Hold the input open until Close cancels it. A write can already have
  // published its file while WaitFor still waits for the workers to drain.
  Session session(runtime, 32 << 20);
  auto source = std::make_shared<PausingSource>(Ids(session, 10).Collect());
  auto operation = detail::vortex::StartWrite(session.FromSource(source), path,
                                               {.overwrite = true}, {.profile = true});
  source->WaitPaused();
  operation.Close();
  CHECK(FileBytes(path) == original);
  CHECK(OnlyFile(dir, "keep.vortex"));
}

void SmallBudget() {
  TempDir dir;
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 32 << 10);
  const auto path = dir.File("budget.vortex");
  ExpectThrows([&] { WriteVortex(Ids(session, 50000).Select({Col("id").Cast(Type::Utf8).Alias("t")}), path); },
               ErrorCode::ResourceLimit);
  CHECK(OnlyFile(dir, ""));
}
#ifdef QUIXOTE_TEST_PARQUET
// A Parquet scan feeding a sink keeps small decimals in private 8-byte storage;
// the Vortex writer must publish them as decimal128.
void ParquetDecimalsToVortex(const Session& s) {
  TempDir dir;
  const auto parquet = dir.File("prices.parquet"), vortex = dir.File("prices.vortex");
  const auto source = Ids(s, 2000).Select({
      Col("id"), NullEveryTenth(Col("id").Cast(Type::Decimal128(12, 2)), Type::Decimal128(12, 2)).Alias("price")});
  WriteParquet(source, parquet);
  const auto profile = WriteVortexWithProfile(ScanParquet(s, parquet), vortex);
  const auto scan = std::ranges::find(profile.operators, "ParquetScan", &OperatorProfile::name);
  CHECK(scan != profile.operators.end() && scan->rows_out == 2000);
  const auto write = std::ranges::find(profile.operators, "VortexWrite", &OperatorProfile::name);
  CHECK(write != profile.operators.end() && write->rows_in == 2000 && write->rows_out == 2000);
  CHECK(write->batches_in > 0 && write->batches_in == write->batches_out);
  const auto read = ScanVortex(s, vortex);
  CHECK(read.schema().fields[1].type == Type::Decimal128(12, 2));
  CHECK(SameRows(read, source));
}
#endif
void StagingUsesOwnerOnlyDirectoryAndFile() {
  TempDir dir;
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 32 << 20);
  const auto target = dir.File("private.vortex");
  {
    detail::vortex::TemporaryPath staged(target, false);
    std::filesystem::path stage_dir;
    for (const auto& entry : std::filesystem::directory_iterator(dir.path())) {
      if (entry.path().filename().string().starts_with("private.vortex.quixote-")) {
        stage_dir = entry.path();
      }
    }
    CHECK(!stage_dir.empty());
    struct stat dir_st{};
    CHECK(::lstat(stage_dir.c_str(), &dir_st) == 0);
    CHECK(S_ISDIR(dir_st.st_mode));
    CHECK((dir_st.st_mode & 0777) == 0700);
    const auto staged_file = stage_dir / "data.vortex";
    struct stat file_st{};
    CHECK(::lstat(staged_file.c_str(), &file_st) == 0);
    CHECK(S_ISREG(file_st.st_mode));
    CHECK((file_st.st_mode & 0777) == 0600);
  }
  CHECK(OnlyFile(dir, ""));
  WriteVortex(Ids(session, 16), target);
  struct stat published_st{};
  CHECK(::lstat(target.c_str(), &published_st) == 0);
  CHECK(S_ISREG(published_st.st_mode));
  CHECK(OnlyFile(dir, "private.vortex"));

  // Simulate another user renaming the staging directory aside in a shared
  // parent and substituting a decoy directory before Vortex opens the sink:
  // writing through the retained fd must leak nothing to the decoy and must
  // still publish the real Vortex file.
  const auto sub_target = dir.File("substituted.vortex");
  std::filesystem::path moved_aside;
  std::filesystem::path decoy_dir;
  {
    detail::vortex::TemporaryPath staged(sub_target, false);
    for (const auto& entry : std::filesystem::directory_iterator(dir.path())) {
      if (entry.path().filename().string().starts_with("substituted.vortex.quixote-")) {
        decoy_dir = entry.path();
      }
    }
    CHECK(!decoy_dir.empty());
    moved_aside = dir.path() / "moved-aside";
    std::filesystem::rename(decoy_dir, moved_aside);
    std::filesystem::create_directory(decoy_dir);
    const auto decoy_file = decoy_dir / "data.vortex";
    { std::ofstream out(decoy_file); }
    ::chmod(decoy_file.c_str(), 0644);

    auto v_session = detail::vortex::SharedSession({});
    auto table = Ids(session, 32).Collect();
    detail::vortex::FileSink sink(*v_session, staged.path(), table.schema());
    for (const auto& batch : table.batches()) sink.Push(batch);
    sink.Close();
    staged.Publish();

    CHECK(std::filesystem::file_size(decoy_file) == 0);
  }
  struct stat sub_st{};
  CHECK(::lstat(sub_target.c_str(), &sub_st) == 0);
  CHECK(S_ISREG(sub_st.st_mode));
  CHECK(CountRows(ScanVortex(session, sub_target)) == 32);
  std::filesystem::remove_all(moved_aside);
  std::filesystem::remove_all(decoy_dir);

  // Deterministic pre-open substitution checks: if staging setup fails because
  // a substituted directory has wrong permissions or already contains a private
  // data.vortex, cleanup must never unlink or modify existing files.
  {
    // Others could put a file into this one.
    const auto open_dir = dir.path() / "substituted-0770";
    std::filesystem::create_directory(open_dir);
    ::chmod(open_dir.c_str(), 0770);
    ExpectThrows([&] {
      (void)detail::vortex::TemporaryPath::OpenStaged(dir.File("open-dir.vortex"), false, open_dir.string());
    }, ErrorCode::IO);
    CHECK(std::filesystem::is_empty(open_dir));
    std::filesystem::remove_all(open_dir);
  }
  {
    const auto bad_perm_dir = dir.path() / "substituted-0755";
    std::filesystem::create_directory(bad_perm_dir);
    ::chmod(bad_perm_dir.c_str(), 0755);
    const auto existing = bad_perm_dir / "data.vortex";
    { std::ofstream out(existing); out << "private-content-0755"; }
    ExpectThrows([&] {
      (void)detail::vortex::TemporaryPath::OpenStaged(dir.File("bad-perm.vortex"), false, bad_perm_dir.string());
    }, ErrorCode::IO);
    CHECK(FileBytes(existing.string()) == "private-content-0755");
    std::filesystem::remove_all(bad_perm_dir);
  }
  {
    const auto pre_populated_dir = dir.path() / "substituted-0700";
    std::filesystem::create_directory(pre_populated_dir);
    ::chmod(pre_populated_dir.c_str(), 0700);
    const auto existing = pre_populated_dir / "data.vortex";
    { std::ofstream out(existing); out << "private-content-0700"; }
    ExpectThrows([&] {
      (void)detail::vortex::TemporaryPath::OpenStaged(dir.File("pre-pop.vortex"), false, pre_populated_dir.string());
    }, ErrorCode::IO);
    CHECK(FileBytes(existing.string()) == "private-content-0700");
    std::filesystem::remove_all(pre_populated_dir);
  }
}
// Not every file system has hard links.
void WithoutHardLinks(const Session& session) {
  TempDir dir;
  const auto path = dir.File("new.vortex");
  no_hard_links = true;
  refused_links = 0;
  WriteVortex(Ids(session, 16), path);
  CHECK(refused_links.exchange(0) == 1 && CountRows(ScanVortex(session, path)) == 16 && OnlyFile(dir, "new.vortex"));
  // Another writer was first. The check for an old file came before that.
  const auto target = dir.File("late.vortex");
  {
    detail::vortex::TemporaryPath staged(target, false);
    { std::ofstream out(target); out << "other"; }
    ExpectThrows([&] { staged.Publish(); }, ErrorCode::IO);
  }
  CHECK(refused_links == 1 && FileBytes(target) == "other");
  no_hard_links = false;
}

// As with Parquet files: a new file has the usual permissions, and one that replaces another keeps those of the old one.
void PermissionsOfThePublishedFile(const Session& session) {
  TempDir dir;
  const auto mode = [](const std::string& path) {
    struct stat info{};
    CHECK(::stat(path.c_str(), &info) == 0);
    return static_cast<int>(info.st_mode & 0777);
  };
  const auto before = ::umask(027);
  const auto path = dir.File("new.vortex"), link = dir.File("link.vortex");
  WriteVortex(Ids(session, 16), path);
  CHECK(mode(path) == 0640);
  int64_t rows = 30;
  for (const int old : {0600, 0644, 0444}) {
    ::chmod(path.c_str(), old);
    WriteVortex(Ids(session, ++rows), path, {.overwrite = true});
    CHECK(mode(path) == old && CountRows(ScanVortex(session, path)) == static_cast<uint64_t>(rows));
  }
  // A link is replaced itself, and nobody gets more than the file behind it allowed.
  ::chmod(path.c_str(), 0600);
  std::filesystem::create_symlink(path, link);
  WriteVortex(Ids(session, 8), link, {.overwrite = true});
  CHECK(!std::filesystem::is_symlink(link) && mode(link) == 0600 && CountRows(ScanVortex(session, path)) == static_cast<uint64_t>(rows));
  ::umask(before);
}
}  // namespace

int main() {
  auto runtime = MakeTestRuntime({4, 2, 512 << 20});
  Session session(runtime, 256 << 20);
  RUN(RoundTripThroughQuery(session));
  RUN(ExistingTargetWithoutOverwriteFails(session));
  RUN(OverwriteThenRescanSeesNewFile(session));
  RUN(InPlaceRewriteWithRestoredMtime(session));
  RUN(NestedColumns(session));
  RUN(FailureLeavesNoFile(session));
  RUN(AbortFreesTheBatches());
  RUN(CancelLeavesNoFile());
  RUN(PerWriteCancelSource());
  RUN(WaitsForAReadAfterALimit());
  RUN(SmallBudget());
  RUN(CancelledOverwriteKeepsOriginal());
  RUN(WithoutHardLinks(session));
  RUN(PermissionsOfThePublishedFile(session));
  RUN(StagingUsesOwnerOnlyDirectoryAndFile());
#ifdef QUIXOTE_TEST_PARQUET
  RUN(ParquetDecimalsToVortex(session));
#endif
  std::cout << "vortex write tests passed\n";
}
