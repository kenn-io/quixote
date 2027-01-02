// SPDX-License-Identifier: MIT
// With little memory, only as many contexts read a Parquet file at once as there is room for.
#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "parquet/file.h"
#include "parquet/file_metadata.h"
#include "parquet/write.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/aggregate_function.h"
#include "quixote/parquet.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "test_platform.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <iterator>
#include <latch>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <thread>
#include <utility>
#include <vector>

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr int64_t kGroups = 4, kGroupRows = 20'000;
constexpr uint64_t kLimit = 4 << 20;

// Four contexts of one query that take their turns on one thread. `step` says what the context does now.
struct Reader {
  Reader(std::shared_ptr<parquet_scan::File> file, uint64_t end_row,
         const std::function<InvokeResult(Reader&, QueryState&, size_t)>& step, size_t usual = 4, uint64_t limit = kLimit,
         uint32_t range_rows = kGroupRows)
      : runtime(MakeTestRuntime({1, 1, 2 * limit})), session(runtime, limit),
        plan(parquet_scan::MakeScan(std::move(file), RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, range_rows)) {
    RuntimeAccess::Start(RuntimeAccess::Bind(session), [&](QueryState& query, size_t index) {
      if (!scan) {
        scan = plan->Open(query.budget(), {.outputs = {0}, .end_row = end_row}, 4, {});
        scan->SetOwner(owner);
      }
      return step(*this, query, index);
    }, limit, {}, 4, {}, false, {}, usual)->Wait();
  }
  ScanResult Next(QueryState& query, size_t index) {
    ScanWork work;
    const auto result = scan->Next(query, index, 8'000, work);
    if (result.status == ScanStatus::Ready) {
      rows += result.rows;
      if (!first) first = index;
    }
    if (result.status == ScanStatus::Waiting && scan->HasToRest(query, index)) {
      CHECK(index != first);
      if (std::ranges::find(resting, index) == resting.end()) resting.push_back(index);
      if (resting.size() == 3) query.Wake();
    }
    return result;
  }
  // If the file is in the cache, no read has to wait, and the only thread could go through all of it with one context. So
  // the first one that has a batch stops there until the others have asked for a part and rest.
  bool OthersHaveToCome(size_t index) const { return index == first && resting.size() < 3; }
  // Takes memory that the query then does not have for its readers.
  void Fill(QueryState& query, uint64_t rest) {
    filled = MutableBuffer::Allocate(query.budget(), query.budget()->state()->Available() - rest).Freeze();
  }
  struct Owner final : ScanOwner {
    std::shared_ptr<const void> Keep() const override { return {}; }
  } owner;
  std::shared_ptr<Runtime> runtime;
  Session session;
  std::shared_ptr<ScanPlan> plan;
  std::unique_ptr<ScanState> scan;
  std::optional<Buffer> filled;
  std::optional<size_t> first;
  std::vector<size_t> resting;  // All that have ever done so.
  uint64_t rows = 0;
  size_t finished = 0;
};

InvokeResult Finish(Reader& reader) {
  if (++reader.finished == 4) reader.scan.reset(), reader.filled.reset();
  return InvokeResult::Finished;
}

// One reads and the others rest. When it takes the last part, they find out that nothing is left. This is also so if the
// query needs only the rows before `end_row`.
void OneAlwaysReads(const std::string& path, uint64_t end_row, uint64_t rows) {
  Reader reader(parquet_scan::OpenFile(path), end_row, [&](Reader& self, QueryState& query, size_t index) {
    if (!self.filled) self.Fill(query, 400 << 10);
    if (self.scan->HasToRest(query, index) || self.OthersHaveToCome(index)) return InvokeResult::Waiting;
    const auto result = self.Next(query, index);
    if (result.status == ScanStatus::Finished) return Finish(self);
    if (result.status == ScanStatus::Waiting) return InvokeResult::Waiting;
    CHECK(self.first == index);
    return InvokeResult::Ready;
  });
  CHECK(reader.rows == rows);
}

// A thread can stand still between two stages, when it has rows and the next stage has not taken anything for them. Here all
// that may read do so at the same time. Then each of them goes on, and the next stage takes as much for its rows as they
// have. That has to fit, however large the limit is. A reader also has the memory of its decompressor: one for all columns with
// Zstandard, and one for each column with Gzip.
void RowsFitWhenAllGoOn(const std::filesystem::path& dir, ParquetCompression compression, size_t columns) {
  constexpr size_t kReaders = 16;
  constexpr uint64_t kRows = 8'192;
  const uint64_t batch = columns * kRows * sizeof(int64_t), most = columns * (3 << 20);
  const auto path = (dir / ("columns" + std::to_string(columns) + ".parquet")).string();
  Session writer(MakeTestRuntime({1, 1, 64 << 20}), 64 << 20);
  std::string numbers;
  ScanProjection projection;
  for (size_t c = 0; c < columns; ++c) {
    numbers += (c ? ", i * 7919 % " : "i % ") + std::to_string(1'000'003 - c) + " AS c" + std::to_string(c);
    projection.outputs.push_back(c);
  }
  WriteParquet(writer.Sql("SELECT " + numbers + " FROM range(" + std::to_string(kReaders * kRows) + ") t(i)"), path, {.compression = compression, .row_group_rows = kRows});
  for (uint64_t limit = most / 8; limit <= most; limit += most / 30) {
    Session session(MakeTestRuntime({1, 1, 2 * limit}), limit);
    const auto plan = parquet_scan::MakeScan(parquet_scan::OpenFile(path), RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, kRows);
    std::unique_ptr<ScanState> scan;
    std::set<size_t> standing;
    bool done = false;
    size_t finished = 0;
    RuntimeAccess::Start(RuntimeAccess::Bind(session), [&](QueryState& query, size_t index) {
      if (!scan) scan = plan->Open(query.budget(), projection, kReaders, {});
      if (done) {
        if (++finished == kReaders) scan.reset();
        return InvokeResult::Finished;
      }
      if (!standing.contains(index) && !scan->HasToRest(query, index)) {
        ScanWork work;
        const auto result = scan->Next(query, index, kRows, work);
        if (result.status == ScanStatus::Yield) return InvokeResult::Ready;
        if (result.status == ScanStatus::Ready) {
          CHECK(result.rows == kRows);
          standing.insert(index);
          query.Wake();  // Perhaps another one may begin now.
        }
      }
      for (size_t i = 0; i < kReaders; ++i) if (!standing.contains(i) && !scan->HasToRest(query, i)) return InvokeResult::Waiting;
      std::vector<Buffer> next;
      for (size_t i = 0; i < standing.size(); ++i) next.push_back(MutableBuffer::Allocate(query.budget(), batch).Freeze());
      done = true;
      query.Wake();
      return InvokeResult::Ready;
    }, limit, {}, kReaders, {}, false, {}, kReaders)->Wait();
    CHECK(standing.size() > (limit < most / 4 * 3 ? 0 : 4));
  }
}

// Memory that something else in the query gives back counts at the next batch, and not only at the next part.
void RoomCountsAtTheNextBatch(const std::string& path) {
  bool freed = false, went_on = false;
  Reader reader(parquet_scan::OpenFile(path), UINT64_MAX, [&](Reader& self, QueryState& query, size_t index) {
    if (!self.filled && !freed) self.Fill(query, 400 << 10);
    if (self.scan->HasToRest(query, index) || self.OthersHaveToCome(index)) return InvokeResult::Waiting;
    const auto rests = [&](size_t other) { return self.scan->HasToRest(query, other); };
    const bool frees = index == self.first && !freed;
    if (frees) {
      CHECK(self.rows < kGroupRows && std::ranges::all_of(self.resting, rests));
      self.filled.reset();
      freed = true;
    }
    const auto result = self.Next(query, index);
    if (frees) {
      // The rest of the page is in memory.
      CHECK(result.status == ScanStatus::Ready && self.rows < kGroupRows && std::ranges::none_of(self.resting, rests));
      went_on = true;
    }
    if (result.status == ScanStatus::Finished) return Finish(self);
    return result.status == ScanStatus::Waiting ? InvokeResult::Waiting : InvokeResult::Ready;
  });
  CHECK(reader.rows == kGroups * kGroupRows && went_on);
}

// A file of the application.
struct InMemory : RandomAccessFile {
  explicit InMemory(const std::string& path) {
    std::ifstream file(path, std::ios::binary);
    bytes.assign(std::istreambuf_iterator<char>(file), {});
  }
  uint64_t size() const override { return bytes.size(); }
  size_t ReadAt(uint64_t offset, std::span<std::byte> to, const CancelToken&) override {
    std::memcpy(to.data(), bytes.data() + offset, to.size());
    return to.size();
  }
  std::string bytes;
};
// Every request counts as a long one, or none does, whatever the clock says.
struct LongWait {
  std::atomic<int64_t>& limit = parquet_scan::HostReadAhead().long_wait;
  const int64_t before = limit.exchange(0);
  ~LongWait() { limit = before; }
};

// The application reads this file. The query has one thread, so the contexts behind the first are only worth it while
// requests take long. Here one of these reads, and the others wait for room. Then requests get fast. It ends its part and
// has to let another one go on, although there is no more room than before.
void OneThatIsTooManyGivesWay(const std::string& path) {
  LongWait wait;
  constexpr size_t kExtra = 2;
  bool gave_way = false;
  Reader reader(std::make_shared<parquet_scan::HostFile>(std::make_shared<InMemory>(path), CancelToken{}), UINT64_MAX,
                [&](Reader& self, QueryState& query, size_t index) {
    if (!self.filled) self.Fill(query, 400 << 10);
    if (self.scan->IsReading(index) || self.scan->HasToRest(query, index)) return InvokeResult::Waiting;
    if (!self.first && index != kExtra) return InvokeResult::Waiting;
    if (self.OthersHaveToCome(index)) return InvokeResult::Waiting;
    if (index == kExtra && self.first) wait.limit = INT64_MAX;
    ScanWork work;
    const bool first = !self.first;
    const auto result = index == kExtra && !first ? self.scan->Next(query, index, 8'000, work) : self.Next(query, index);
    if (index == kExtra && !first && result.status == ScanStatus::Ready) self.rows += result.rows;
    if (first && self.first) query.Wake();
    if (result.status == ScanStatus::Finished) return Finish(self);
    if (result.status != ScanStatus::Waiting) return InvokeResult::Ready;
    // It has given out all rows of its part and does not begin another one.
    if (index == kExtra && self.rows == kGroupRows && !std::exchange(gave_way, true))
      CHECK(!self.scan->IsReading(index) && self.scan->HasToRest(query, index) && !self.scan->HasToRest(query, 0));
    return InvokeResult::Waiting;
  }, 1);
  CHECK(gave_way && reader.rows == kGroups * kGroupRows);
}

// What all contexts read ahead takes at most a quarter of the memory. Here three of them ask while requests take long.
// Then requests get fast, and one more asks when only one may read from then on. The first three still count.
void WindowsShareAQuarter(const std::string& path, uint64_t rows) {
  constexpr uint64_t kMemory = 32 << 20;
  struct Held final : InMemory {
    using InMemory::InMemory;
    size_t ReadAt(uint64_t offset, std::span<std::byte> to, const CancelToken& cancel) override {
      if (planned) {
        asked += to.size();
        ++calls;
        go.wait();
      }
      return InMemory::ReadAt(offset, to, cancel);
    }
    std::atomic<bool> planned{false};
    std::atomic<int> calls{0};
    std::atomic<uint64_t> asked{0};
    std::latch go{1};
  };
  LongWait wait;
  const auto file = std::make_shared<Held>(path);
  std::array<bool, 4> begun{};
  uint64_t at_once = 0;
  Reader reader(std::make_shared<parquet_scan::HostFile>(file, CancelToken{}), UINT64_MAX,
                [&](Reader& self, QueryState& query, size_t index) {
    if (self.scan->IsReading(index) || self.scan->HasToRest(query, index)) return InvokeResult::Waiting;
    const auto others = std::count(begun.begin() + 1, begun.end(), true);
    if (!index && others < 3) return InvokeResult::Waiting;
    file->planned = true;
    const bool first = !std::exchange(begun[index], true);
    ScanWork work;
    const auto result = self.scan->Next(query, index, 8'000, work);
    if (result.status == ScanStatus::Ready) self.rows += result.rows;
    if (first) {
      // A query ends only after its reads. So a failure must not leave them waiting.
      if (result.status != ScanStatus::Waiting || !self.scan->IsReading(index)) file->go.count_down();
      CHECK(result.status == ScanStatus::Waiting && self.scan->IsReading(index));
      if (index && others == 2) {
        wait.limit = INT64_MAX;
        query.Wake();
      }
      if (!index) {
        while (file->calls < 4) std::this_thread::yield();
        at_once = file->asked;
        file->go.count_down();
      }
    }
    if (result.status == ScanStatus::Finished) return Finish(self);
    return result.status == ScanStatus::Waiting ? InvokeResult::Waiting : InvokeResult::Ready;
  }, 1, kMemory, UINT32_MAX);  // Each row group is one part.
  CHECK(at_once > kMemory / 8 && at_once <= kMemory / 4);
  CHECK(reader.rows == rows);
}

// A context without a part to read has no state of a reader either.
void NoReadersWithoutAPart(const std::string& path) {
  auto runtime = MakeTestRuntime({1, 1, 2 * kLimit});
  Session session(runtime, kLimit);
  const auto plan = parquet_scan::MakeScan(parquet_scan::OpenFile(path), RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, kGroupRows);
  RuntimeAccess::Start(session, [&](QueryState& query, size_t) {
    const auto taken = [&](size_t contexts) {
      const auto before = query.budget()->state()->Available();
      const auto scan = plan->Open(query.budget(), {.outputs = {0}}, contexts, {});
      return before - query.budget()->state()->Available();
    };
    CHECK(taken(64) == taken(kGroups) && taken(kGroups) > taken(1));
    const auto scan = plan->Open(query.budget(), {.outputs = {0}}, 64, {});
    ScanWork work;
    CHECK(scan->Next(query, kGroups, 100, work).status == ScanStatus::Finished);
    CHECK(scan->NextOrdinal(63) == ScanState::no_more_rows && scan->NextOrdinal(0) == 0);
    return InvokeResult::Finished;
  }, kLimit, {}, 1)->Wait();
}
// A scan asks what a reader needs for each part of a row group. With many columns it takes longer to decode their entries in the footer
// than to read a few rows, so it does that once each time. The columns have no dictionary, so the footer does not tell how many pages
// they have, and the scan looks at the place of the index as well.
void WideTablesDecodeFewEntries(const std::filesystem::path& dir) {
  constexpr uint64_t kColumns = 60, kWideGroups = 40;
  const auto path = (dir / "wide.parquet").string();
  std::string columns = "i";
  for (uint64_t c = 1; c < kColumns; ++c) columns += ", i + " + std::to_string(c) + " AS c" + std::to_string(c);
  Session session(MakeTestRuntime({1, 1, 256 << 20}), 128 << 20);
  WriteParquet(session.Sql("SELECT " + columns + " FROM range(" + std::to_string(kWideGroups * 50) + ") t(i)"), path, {.row_group_rows = 50, .page_rows = 50});
  EnableParquetSql(session);
  static std::atomic<uint64_t> decoded;
  parquet_scan::EntriesDecoded() = &decoded;
  for (const auto& [sql, rows] : {std::pair("SELECT * FROM '" + path + "'", kWideGroups * 50), {"SELECT * FROM '" + path + "' WHERE c1 % 90 = 7 ORDER BY c2 DESC LIMIT 5", 5}}) {
    const auto before = decoded.load();
    CHECK(session.Sql(sql).Collect().num_rows() == rows);
    CHECK(decoded - before <= 2 * kColumns * kWideGroups);  // Once for the memory of a reader, and once to read.
  }
  parquet_scan::EntriesDecoded() = nullptr;
}

// Threads read several files of a union at the same time. One page of each fits into the memory of the query, and those of
// all threads do not. So they have to count their readers together.
void FilesOfAUnionFitTogether(const std::filesystem::path& dir) {
  constexpr int kFiles = 12;
  // A page has 1.2 MiB, and its reader needs 3. Two more pages can be in use then, by threads that stand still with a batch
  // of theirs. So with less than 6.4 MiB some orders do not fit, also with one file after the other.
  constexpr uint64_t kPageRows = 160'000, kThreads = 4, kMemory = 7 << 20;
  const auto query_bytes = ReadAheadSettings().query_bytes.exchange(kMemory / kThreads);
  // Numbers that need all of their 64 bits.
  const auto rows = "SELECT CAST(sin(i) * 9e18 AS BIGINT) AS x FROM range(" + std::to_string(kPageRows) + ") t(i)";
  std::vector<std::string> files;
  std::vector<Cell> positive;
  {
    Session writer(MakeTestRuntime({1, 1, 64 << 20}), 64 << 20);
    for (int i = 0; i < kFiles; ++i) {
      files.push_back((dir / ("union" + std::to_string(i) + ".parquet")).string());
      if (i) std::filesystem::copy_file(files.front(), files.back());
      else WriteParquet(writer.Sql(rows), files.back(), {.compression = ParquetCompression::Zstd, .row_group_rows = kPageRows, .page_rows = kPageRows});
    }
    positive = Values(writer.Sql("SELECT " + std::to_string(kFiles) + " * count(*) FROM (" + rows + ") t WHERE x > 0").Collect());
  }
  auto runtime = MakeTestRuntime({kThreads, 2, 2 * kMemory});
  for (int i = 0; i < 6; ++i) {
    Session session(runtime, kMemory);
    std::optional<Query> all;
    for (const auto& file : files) all = all ? all->UnionAll(ScanParquet(session, file)) : ScanParquet(session, file);
    CHECK(Values(all->Filter(Col("x").Greater(Lit(int64_t{0}))).Select({CountRows().Alias("n")}).Collect()) == positive);
  }
  ReadAheadSettings().query_bytes = query_bytes;
}

// A thread can stand still for long while it works on rows. Here three of four do so, each with rows of another file, and the
// fourth one goes on. The readers of those files have ended, so it would be the only one, but those rows are still in memory.
// With the files one after the other, 5 MiB are enough for every order of the steps.
void RowsInUseCountAfterTheirReader(const std::filesystem::path& dir) {
  constexpr uint64_t kThreads = 4, kMemory = 5 << 20;
  const auto [runtime, order] = ChosenOrder::Make({kThreads, 2, 2 * kMemory});
  Session session(runtime, kMemory);
  std::set<int64_t> held;
  uint64_t turn = 0;
  session.RegisterAggregate("held_rows", Aggregate<int64_t>{
      .arguments = {Type::Int64, Type::Int64}, .result = Type::Int64,
      .create = [](const AggregateRequest&) { return int64_t{0}; },
      .update = [&, order = order](const Batch& rows, AggregateStates<int64_t> states) {
        for (size_t i = 0; i < states.size(); ++i) ++states[i];
        const auto& column = Columns(rows)[0];
        int64_t file;
        std::memcpy(&file, column.values.data() + column.offset * sizeof(file), sizeof(file));
        if (held.size() == kThreads - 1 || held.contains(file) || ++turn % 2) return;
        held.insert(file);
        order->RunOthers();
        held.erase(file);
      },
      .merge = [](AggregateStates<int64_t> from, AggregateStates<int64_t> into) { for (size_t i = 0; i < from.size(); ++i) into[i] += from[i]; },
      .finish = [](AggregateStates<const int64_t> states) {
        std::vector<Cell> counts;
        for (size_t i = 0; i < states.size(); ++i) counts.push_back(states[i]);
        return FixtureBatch({{{"n", Type::Int64, true, {}}}, {}}, {counts});
      }});
  // The files of the test above.
  std::optional<Query> all;
  for (int64_t i = 0; i < 12; ++i) {
    auto file = ScanParquet(session, (dir / ("union" + std::to_string(i) + ".parquet")).string()).Select({Lit(i).Alias("file"), Col("x")});
    all = all ? all->UnionAll(file) : file;
  }
  session.RegisterQuery("files", *all);
  const auto query_bytes = ReadAheadSettings().query_bytes.exchange(kMemory / kThreads);
  for (uint64_t seed = 0; seed < 4; ++seed) {
    order->Seed(seed);
    auto stream = session.Sql("SELECT held_rows(file, x) FROM files WHERE x > 0").Stream();
    CHECK(order->TakeAll(stream) == 1);
  }
  ReadAheadSettings().query_bytes = query_bytes;
}
// A list column is put together for its whole row group, and not batch by batch. So a reader needs the memory for that, and a limit
// that is enough for one of them is enough for a query that could have eight.
void ListsNeedTheirWholeRowGroup(const std::filesystem::path& dir) {
  constexpr uint32_t kRows = 3'000, kRowGroups = 8;
  const auto path = (dir / "lists.parquet").string();
  // Each text is in the file once for its row group, so the column takes far less there than in memory.
  const std::string text = "repeat(CAST(i % 50 + 100 AS VARCHAR), 20)";
  // The places of such small values take far more than these do: one for each item while a page is read, and some for each list.
  std::string flags = "[i % 2 = 0", several = "{'a': [i % 2 = 0]";
  for (int k = 3; k < 42; ++k) flags += ", i % " + std::to_string(k) + " = 0";
  for (const char* name : {"b", "c", "d", "e", "f", "g", "h"}) several += std::string(", '") + name + "': [i % 3 = 0]";
  WriteParquet(Session(MakeTestRuntime({1, 1, 128 << 20}), 128 << 20).Sql(
                   "SELECT i, [" + text + ", " + text + ", " + text + "] AS texts, [i, i + 1, i + 2, i + 3] AS numbers, " + flags + "] AS flags, " + several + "} AS several FROM range(" + std::to_string(kRows * kRowGroups) + ") t(i)"),
               path, {.row_group_rows = kRows, .page_rows = kRows / 2});
  const auto works = [&](size_t contexts, const char* columns, bool filters, uint64_t limit, uint64_t seed) {
    const auto [runtime, order] = ChosenOrder::Make({contexts, 1, 64 << 20});
    order->Seed(seed);
    Session session(runtime, limit);
    EnableParquetSql(session);
    auto stream = session.Sql(std::string("SELECT ") + columns + " FROM '" + path + "'" + (filters ? " WHERE i % 3 > 0" : "")).Stream();
    try { CHECK(order->TakeAll(stream) == kRows * kRowGroups - (filters ? (kRows * kRowGroups + 2) / 3 : 0)); }
    catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      return false;
    }
    return true;
  };
  for (const auto& [columns, filters] : {std::pair("texts", false), {"numbers", false}, {"flags", false}, {"several", false}, {"numbers, i, texts", true}}) {
    uint64_t limit = 256 << 10;
    while (!works(1, columns, filters, limit, 0)) limit += limit / 4;
    for (const auto more : {1.25, 3.0})
      for (uint64_t seed = 0; seed < 2; ++seed)
        if (!works(8, columns, filters, static_cast<uint64_t>(more * static_cast<double>(limit)), seed))
          throw std::runtime_error(std::string(columns) + (filters ? " with a filter: " : ": ") + std::to_string(limit) + " bytes are enough for one context, and " + std::to_string(more) + " times that is not for eight");
  }
}
// The scan has only as many contexts as the file has parts, and the stage asks for all of its own whether their rows can wait.
void MoreContextsThanParts(const std::filesystem::path& dir) {
  const auto path = (dir / "one.parquet").string();
  WriteParquet(Session(MakeTestRuntime({1, 1, 64 << 20}), 64 << 20).Sql("SELECT i FROM range(50000) t(i)"), path, {.row_group_rows = 50'000});
  const auto [runtime, order] = ChosenOrder::Make({8, 1, 64 << 20});
  Session session(runtime, 8 << 20);
  for (uint64_t seed = 0; seed < 4; ++seed) {
    order->Seed(seed);
    auto stream = ScanParquet(session, path).Filter(Col("i").Greater(Lit(int64_t{9}))).Stream();
    CHECK(order->TakeAll(stream) == 49'990);
  }
}

// A context keeps batches until the rows before them are out, and a file needs all rows of a row group at once. That counts when a
// reader begins, and when a context goes on while rows wait. So if a limit is enough, each larger one is too, in every order of the
// steps. Nearly all rows pass the condition. A row group has 1.5 MiB, and one thread can write it with a little more than 3 MiB.
// In the last case the query makes six more columns, of which the scan knows nothing.
void LargerLimitsAreEnoughToo(const std::filesystem::path& dir) {
  struct Nowhere final : parquet_write::WriteFile {
    void Write(std::span<const std::byte>) override {}
    void Finish() override {}
    void RequestCancel() noexcept override {}
  };
  constexpr uint32_t kRows = 65'536, kRowGroups = 12;
  const auto path = (dir / "three.parquet").string();
  WriteParquet(Session(MakeTestRuntime({1, 1, 128 << 20}), 128 << 20).Sql(
                   "SELECT i, i * 7919 % 1000002 AS a, i * 7919 % 1000001 AS b FROM range(" + std::to_string(kRows * kRowGroups) + ") t(i)"),
               path, {.row_group_rows = kRows});
  const struct { bool writes, makes; double limit; } cases[]{
      {false, false, 1.3}, {false, false, 2.6}, {true, false, 3.3}, {true, false, 5.6}, {true, true, 7}, {true, true, 12}, {true, true, 19}, {true, true, 20}};
  for (uint64_t seed = 0; const auto& c : cases) {
    const auto [runtime, order] = ChosenOrder::Make({8, 2, 256 << 20});
    order->Seed(seed);
    if (seed++ % 2) order->LetSomeWait(10);
    Session session(runtime, static_cast<uint64_t>(c.limit * (1 << 20)));
    auto query = ScanParquet(session, path).Filter(Col("i").Greater(Lit(int64_t{5})));
    if (c.makes) {
      std::vector<Expr> columns{Col("i")};
      for (int64_t k = 1; k < 7; ++k) columns.push_back(Col(k % 2 ? "a" : "b").Add(Lit(k)).Alias("made" + std::to_string(k)));
      query = query.Select(columns);
    }
    if (c.writes) {
      auto write = parquet_write::StartWrite(query, std::make_shared<Nowhere>(), {.row_group_rows = kRows}, {});
      order->RunAll();
      CHECK(write.WaitFor(std::chrono::milliseconds(0)));
      write.Finish();
    } else {
      auto stream = query.Stream();
      CHECK(order->TakeAll(stream) == kRows * kRowGroups - 6);
    }
  }
}
// Wide non-Parquet scans cap concurrent contexts (and single-context steps when needed) to the query budget,
// so 50-column filters, projections, and Parquet writes fit at tight limits across many contexts.
void WideNonParquetScanFitsTightLimits() {
  struct Nowhere final : parquet_write::WriteFile {
    void Write(std::span<const std::byte>) override {}
    void Finish() override {}
    void RequestCancel() noexcept override {}
  };
  const auto select_cols = [](int count) {
    std::string cols = "i";
    for (int k = 1; k < count; ++k) cols += ", i + " + std::to_string(k) + " AS c" + std::to_string(k);
    return cols;
  };
  const auto [runtime, order] = ChosenOrder::Make({16, 2, 256 << 20});
  const std::string sql50_filter = "SELECT " + select_cols(50) + " FROM range(500000) AS t(i) WHERE i % 10 > 0";
  const std::string sql50_proj = "SELECT " + select_cols(50) + " FROM range(500000) AS t(i)";
  for (uint64_t seed = 0; seed < 2; ++seed) {
    order->Seed(seed);
    order->LetSomeWait(seed % 2 ? 50 : 1);
    Session session(runtime, 8 << 20);
    auto stream = session.Sql(sql50_filter).Stream();
    CHECK(order->TakeAll(stream) == 450'000);
  }
  for (uint64_t seed = 0; seed < 2; ++seed) {
    order->Seed(seed);
    order->LetSomeWait(seed % 2 ? 50 : 1);
    Session session(runtime, 8 << 20);
    auto stream = session.Sql(sql50_proj).Stream();
    CHECK(order->TakeAll(stream) == 500'000);
  }
  const std::string sql12 = "SELECT " + select_cols(12) + " FROM range(500000) AS t(i) WHERE i % 10 > 0";
  for (uint64_t seed = 0; const uint64_t limit_mib : {20u, 64u}) {
    order->Seed(seed);
    order->LetSomeWait(seed++ % 2 ? 50 : 1);
    Session session(runtime, limit_mib << 20);
    auto write = parquet_write::StartWrite(session.Sql(sql12), std::make_shared<Nowhere>(), {.row_group_rows = 65'536}, {});
    order->RunAll();
    CHECK(write.WaitFor(std::chrono::milliseconds(0)));
    write.Finish();
  }
}

// Wide filters over in-memory tables and channels cap concurrent contexts, while unfiltered pass-through
// columns are priced at zero so adding one narrow column does not split small batches.
void WideTableAndChannelFilterFitManyContexts() {
  std::string cols = "i AS c0";
  for (int k = 1; k < 50; ++k) cols += ", i + " + std::to_string(k) + " AS c" + std::to_string(k);
  const auto table = Session(MakeTestRuntime({1, 1, 256 << 20}), 256 << 20)
                         .Sql("SELECT " + cols + " FROM range(300000) AS t(i)")
                         .Collect();
  const auto [runtime, order] = ChosenOrder::Make({16, 2, 256 << 20});
  for (uint64_t seed = 0; const uint64_t limit_mib : {8u, 16u}) {
    order->Seed(seed);
    order->LetSomeWait(seed++ % 2 ? 50 : 1);
    Session session(runtime, limit_mib << 20);
    session.RegisterTable("wide", table);
    auto stream = session.Sql("SELECT * FROM wide WHERE c0 % 10 > 0").Stream();
    CHECK(order->TakeAll(stream) == 270'000);
  }
  const std::string chan_sql = "SELECT * FROM (SELECT " + cols + " FROM range(300000) AS t(i)) WHERE c0 % 10 > 0";
  for (uint64_t seed = 0; const uint64_t limit_mib : {8u, 16u}) {
    order->Seed(seed);
    order->LetSomeWait(seed++ % 2 ? 50 : 1);
    Session session(runtime, limit_mib << 20);
    auto stream = session.Sql(chan_sql).Stream();
    CHECK(order->TakeAll(stream) == 270'000);
  }
  // Unfiltered projection passing 50 wide columns through and adding one 1-byte boolean keeps a 512-row batch whole.
  const auto small = Session(MakeTestRuntime({1, 1, 64 << 20}), 64 << 20)
                         .Sql("SELECT " + cols + " FROM range(512) AS t(i)")
                         .Collect();
  const auto narrow_rt = MakeTestRuntime({1, 1, 64 << 20});
  Session narrow_session(narrow_rt, 64 << 20);
  narrow_session.RegisterTable("small_wide", small);
  const auto out = narrow_session.Sql("SELECT *, TRUE AS flag FROM small_wide").Collect({.memory_limit = 64 << 10});
  CHECK(out.batches().size() == 1 && out.num_rows() == 512);
}

// The scan of such a source does not say whether rows can wait. So a stream only lets them wait if each context has plenty of memory.
void OtherSourcesNeedNoMore() {
  const auto [runtime, order] = ChosenOrder::Make({8, 2, 256 << 20});
  for (uint64_t seed = 0; seed < 4; ++seed) {
    order->Seed(seed);
    order->LetSomeWait(seed % 2 ? 50 : 1);
    Session session(runtime, 18 << 20);
    auto stream = session.Sql("SELECT i, i * 2 AS a, i * 3 AS b, i * 5 AS c, i + 1 AS d, i + 2 AS e FROM range(1000000) AS t(i) WHERE i % 7 <> 0").Stream();
    CHECK(order->TakeAll(stream) == 857'142);
  }
}
}  // namespace

int main() {
  const auto dir = MakeTestDirectory("quixote-readers-fit");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  const auto path = (dir / "data.parquet").string();
  {
    std::vector<Cell> values;
    for (int64_t i = 0; i < kGroups * kGroupRows; ++i) values.push_back(i * 7919 % 100'003);
    auto runtime = MakeTestRuntime({1, 1, 64 << 20});
    Session session(runtime, 64 << 20);
    const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
    WriteParquet(session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {values})})), path,
                 {.compression = ParquetCompression::Uncompressed, .row_group_rows = kGroupRows});
  }
  RUN(OneAlwaysReads(path, UINT64_MAX, kGroups * kGroupRows));
  RUN(OneAlwaysReads(path, kGroupRows + 1, 2 * kGroupRows));
  RUN(RowsFitWhenAllGoOn(dir, ParquetCompression::Zstd, 2));
  RUN(RowsFitWhenAllGoOn(dir, ParquetCompression::Gzip, 6));
  RUN(RoomCountsAtTheNextBatch(path));
  RUN(OneThatIsTooManyGivesWay(path));
  // Numbers that need all of their 64 bits. So each row group has about an eighth of the memory in that test.
  constexpr uint64_t kLargeRows = 4 * 500'000;
  const auto large = (dir / "large.parquet").string();
  WriteParquet(Session(MakeTestRuntime({1, 1, 64 << 20}), 64 << 20).Sql("SELECT CAST(sin(i) * 9e18 AS BIGINT) AS x FROM range(" + std::to_string(kLargeRows) + ") t(i)"),
               large, {.compression = ParquetCompression::Uncompressed, .row_group_rows = kLargeRows / 4});
  RUN(WindowsShareAQuarter(large, kLargeRows));
  RUN(NoReadersWithoutAPart(path));
  RUN(WideTablesDecodeFewEntries(dir));
  RUN(FilesOfAUnionFitTogether(dir));
  RUN(RowsInUseCountAfterTheirReader(dir));
  RUN(ListsNeedTheirWholeRowGroup(dir));
  RUN(MoreContextsThanParts(dir));
  RUN(LargerLimitsAreEnoughToo(dir));
  RUN(WideNonParquetScanFitsTightLimits());
  RUN(WideTableAndChannelFilterFitManyContexts());
  RUN(OtherSourcesNeedNoMore());
}
