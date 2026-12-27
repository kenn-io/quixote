// SPDX-License-Identifier: MIT
#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <memory_resource>
#include <optional>
#include <span>
#include <string>
#include <vector>
#include "check.h"
#include "give_way.h"
#include "memory.h"
#include "parquet/brotli_codec.h"
#include "parquet/column.h"
#include "parquet/file.h"
#include "parquet_field_ids.h"
#include "parquet_pages.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "test_platform.h"

// This program stands in for an application with its own Brotli library. The
// link fails if Quixote defines these names too, and a call into them aborts.
extern "C" {
void* BrotliDecoderCreateInstance(void*, void*, void*) { std::abort(); }
void BrotliDecoderDestroyInstance(void*) { std::abort(); }
int BrotliDecoderDecompressStream(void*, void*, void*, void*, void*, void*) { std::abort(); }
int BrotliDecoderDecompress(size_t, const void*, void*, void*) { std::abort(); }
int BrotliDecoderHuffmanTreeGroupInit(void*, void*, size_t, size_t, size_t) { std::abort(); }
int BrotliDecoderStateInit(void*, void*, void*, void*) { std::abort(); }
int BrotliWarmupBitReader(void*) { std::abort(); }
void* BrotliSharedDictionaryCreateInstance(void*, void*, void*) { std::abort(); }
void* BrotliGetTransforms() { std::abort(); }
}

using namespace quixote;
using quixote::detail::parquet_brotli::Decoder;
using Wire = std::vector<uint8_t>;

namespace {
// Counts live bytes and can fail from one allocation on, as a full query budget would.
class TestMemory final : public std::pmr::memory_resource {
 public:
  explicit TestMemory(int fail_at = -1) : fail_at_(fail_at) {}
  size_t live = 0, peak = 0;
  int allocations = 0;

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    const auto index = allocations++;
    if (fail_at_ >= 0 && index >= fail_at_)
      throw EngineError(ErrorCode::ResourceLimit, "allocation " + std::to_string(index));
    live += bytes;
    peak = std::max(peak, live);
    return std::pmr::new_delete_resource()->allocate(bytes, alignment);
  }
  void do_deallocate(void* address, size_t bytes, size_t alignment) override {
    live -= bytes;
    std::pmr::new_delete_resource()->deallocate(address, bytes, alignment);
  }
  bool do_is_equal(const memory_resource& other) const noexcept override { return this == &other; }
  int fail_at_;
};

// Empty for a stream that the decoder calls invalid.
std::optional<std::string> Decode(std::span<const uint8_t> wire, size_t size, size_t step = SIZE_MAX,
                                  size_t* calls = nullptr) {
  auto memory = std::make_shared<TestMemory>();
  std::optional<std::string> output(std::in_place, size, '?');
  try {
    Decoder decoder(memory);
    decoder.Begin(std::as_bytes(wire), std::as_writable_bytes(std::span(*output)));
    for (size_t quantum = step; !decoder.Advance(quantum); quantum = step)
      if (calls) ++*calls;
    CHECK(memory->live == 0);  // A finished page keeps no window.
    CHECK(memory->peak <= quixote::detail::parquet_brotli::WorkspaceBound(size));
  } catch (const EngineError& error) {
    CHECK(error.code() == ErrorCode::Invalid);
    output.reset();
  }
  CHECK(memory->live == 0);
  return output;
}

// A 64 KiB window, one stored block "abc", then an empty last block.
const Wire stored{0x20, 0, 0x10, 'a', 'b', 'c', 3};
// Written by Brotli 1.x at quality 11. Most words come from the format's static
// dictionary and the second "the government of the United" from the window.
const std::string sentence = "The government of the United States, the government of the United Kingdom";
const Wire words{0x1b, 0x48, 0x00, 0xf8, 0xa5, 0xcc, 0xde, 0x52, 0x98, 0x61, 0xa4, 0xe9,
                 0x3e, 0xc2, 0xd9, 0xc7, 0x1f, 0x90, 0xff, 0x3a, 0xc0, 0x00, 0x01};
// 100,000 times "a" at quality 5.
const Wire repeated{91, 159, 134, 1, 64, 34, 44, 30, 11, 36, 203, 47, 0};

void ValidStreams() {
  for (size_t step : {size_t{1}, size_t{3}, size_t{64}, SIZE_MAX}) {
    CHECK(Decode(Wire{6}, 0, step) == "");
    CHECK(Decode(stored, 3, step) == "abc");
    CHECK(Decode(words, sentence.size(), step) == sentence);
  }
  CHECK(Decode(repeated, 100000) == std::string(100000, 'a'));
}

void CorruptStreams() {
  struct Case { Wire wire; std::string text; };
  for (const auto& [wire, text] : {Case{stored, "abc"}, Case{words, sentence}}) {
    for (size_t step : {size_t{1}, size_t{5}, SIZE_MAX}) {
      for (size_t n = 0; n < wire.size(); ++n) CHECK(!Decode(std::span(wire).first(n), text.size(), step));
      for (size_t size : {size_t{0}, text.size() - 1, text.size() + 1, text.size() + 5000})
        CHECK(!Decode(wire, size, step));
      // Data after the stream, whether or not it is a valid stream itself.
      for (uint8_t extra : {0, 6, 255}) {
        auto longer = wire;
        longer.push_back(extra);
        CHECK(!Decode(longer, text.size(), step));
      }
    }
    // The format has no checksum, so a flipped bit can decode to other text of
    // the same size, or only change the window. The step size must not matter.
    for (size_t bit = 0; bit < 8 * wire.size(); ++bit) {
      auto damaged = wire;
      damaged[bit / 8] ^= 1 << (bit % 8);
      CHECK(Decode(damaged, text.size()) == Decode(damaged, text.size(), 1));
    }
  }
  CHECK(!Decode(repeated, 99999) && !Decode(repeated, 100001));
  // What a query says about a page.
  const auto says = [](const Wire& wire, size_t size) {
    std::string output(size, '?');
    return test::Fails(ErrorCode::Invalid, [&] {
      Decoder decoder(std::make_shared<TestMemory>());
      decoder.Begin(std::as_bytes(std::span(wire)), std::as_writable_bytes(std::span(output)));
      for (size_t quantum = 1000; !decoder.Advance(quantum); quantum = 1000) {}
    });
  };
  CHECK(says({0x20, 0, 0x10, 'a'}, 3).starts_with("truncated Brotli data") && says({0x20, 0, 0x10, 'a', 'b', 'c', 3, 0}, 3).starts_with("unexpected data after the Brotli stream"));
  CHECK(says(stored, 4).starts_with("Brotli data is shorter than") && says(stored, 2).starts_with("Brotli data is longer than"));
  CHECK(says(Wire(30, 0xff), 3).starts_with("corrupt Brotli data"));
  CHECK(!Decode(Wire{0x11, 0x3f, 0x06}, 0));  // Only the large-window extension defines this header.
}

// A scan checks for cancellation between calls. Neither a page that expands from
// a few bytes nor input that produces nothing may finish in a single call.
void BoundedSteps() {
  size_t calls = 0;
  CHECK(Decode(repeated, 100000, 1000, &calls) == std::string(100000, 'a'));
  CHECK(calls >= 99);
  Wire skipped{0xac, 0x63};  // A 200-byte metadata block.
  skipped.resize(202);
  skipped.push_back(3);
  calls = 0;
  CHECK(Decode(skipped, 0, 10, &calls) == "");
  CHECK(calls >= 20);
}

// The budget can run out at any allocation, and then the decoder may try others
// before it returns. The first error reaches the caller unchanged, and
// destroying the decoder gives back what it already held.
void FailedAllocations() {
  int failures = 0;
  for (;; ++failures) {
    auto memory = std::make_shared<TestMemory>(failures);
    std::string output(sentence.size(), '?');
    try {
      Decoder decoder(memory);
      decoder.Begin(std::as_bytes(std::span(words)), std::as_writable_bytes(std::span(output)));
      size_t quantum = SIZE_MAX;
      CHECK(decoder.Advance(quantum));
      CHECK(output == sentence);
      break;
    } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::ResourceLimit);
      CHECK(error.what() == "allocation " + std::to_string(failures));
    }
    CHECK(memory->live == 0);
  }
  CHECK(failures >= 5);  // State, dictionary, block trees, prefix codes and window.
}

// Cancelling a query destroys a decoder in the middle of a page. A reader may
// also start its next page there.
void AbandonedPages() {
  auto memory = std::make_shared<TestMemory>();
  std::string output(100000, '?'), next(sentence.size(), '?');
  {
    Decoder decoder(memory);
    decoder.Begin(std::as_bytes(std::span(repeated)), std::as_writable_bytes(std::span(output)));
    size_t quantum = 1000;
    CHECK(!decoder.Advance(quantum));
    CHECK(memory->live >= 100000);  // The window counts against the query.
    decoder.Begin(std::as_bytes(std::span(words)), std::as_writable_bytes(std::span(next)));
    CHECK(memory->live < 100000);
    quantum = 1000;
    CHECK(decoder.Advance(quantum) && next == sentence);
    decoder.Begin(std::as_bytes(std::span(repeated)), std::as_writable_bytes(std::span(output)));
    quantum = 1000;
    CHECK(!decoder.Advance(quantum));
  }
  CHECK(memory->live == 0);
}

// The same through a column reader, which charges the query for the page and
// the decoder. The page holds 25,000 INT32 values of 0x61616161.
void ColumnPages() {
  using namespace quixote::detail;
  using namespace quixote::detail::parquet_scan;
  Wire wire{0x15, 0, 0x15, 0xc0, 0x9a, 0x0c, 0x15, 26,              // V1 data page: 100000 bytes from 13
            0x2c, 0x15, 0xd0, 0x86, 0x03, 0x15, 0, 0x15, 6, 0x15, 6, 0, 0};  // 25000 PLAIN values
  wire.insert(wire.end(), repeated.begin(), repeated.end());
  for (bool abandon : {false, true}) {
    auto ledger = std::make_shared<MemoryLedger>();
    {
      auto budget = std::make_shared<QueryBudget>(ledger, 1 << 20);
      BudgetResource resource(budget);
      std::pmr::vector<int16_t> levels(&resource);
      ZstdDecoder zstd(budget);
      ColumnReader reader(budget, zstd, Type::Int32, false, 25000, Codec::Brotli, {4, false});
      PageInput input(budget, 0, wire.size());
      size_t quantum = 1000, steps = 0;
      while (!reader.Prepare(input, quantum)) {
        if (reader.decoding()) {
          quantum = 1000;
          if (++steps == 50 && abandon) break;
          continue;
        }
        auto dest = input.read_buffer();
        std::memcpy(dest.data(), wire.data() + input.read_offset(), dest.size());
        input.CompleteRead();
      }
      if (abandon) {
        CHECK(reader.decoding() && ledger->stats().working_live_bytes >= 200000);  // Page and window.
      } else {
        CHECK(steps >= 99);
        const auto values = reader.Read(25000, levels).values;
        CHECK(std::string(reinterpret_cast<const char*>(values.data()), values.size()) == std::string(100000, 'a'));
      }
    }
    CHECK(ledger->stats().working_live_bytes == 0);
  }
}

// The page of `flat` has 13 bytes in the file and 400,000 behind the decoder, which takes several steps. That of `mixed` is stored,
// so it still has to be read when the first step is done. Another query on the only thread interrupts the scan there. The scan has to
// finish `flat` before it starts on `mixed`, or it holds the pages and the windows of both.
void OneWindowAtATime() {
  using namespace quixote::test;
  constexpr int32_t kRows = 100'000;
  constexpr size_t kBytes = 4 * size_t{kRows};
  const Wire many{91, 127, 26, 6, 64, 34, 44, 30, 11, 36, 71, 194, 0};  // 400,000 times "a" at quality 5.
  std::string values;
  for (size_t i = 0; i < kBytes; ++i) values += static_cast<char>(i * 2654435761 >> 13);
  const auto mixed = DataPage({.values = values, .count = kRows}, false, Codec::BROTLI);
  auto header = pages::Header(format::PageType::DATA_PAGE, kBytes, many.size());
  format::DataPageHeader data;
  data.__set_num_values(kRows);
  data.__set_encoding(format::Encoding::PLAIN);
  data.__set_definition_level_encoding(format::Encoding::RLE);
  data.__set_repetition_level_encoding(format::Encoding::RLE);
  header.__set_data_page_header(data);
  const auto flat = pages::Thrift(header) + std::string(many.begin(), many.end());
  const auto file = WithFooter(*OneColumn(PageType("mixed", format::Type::INT32), kRows, mixed + flat), [&](format::FileMetaData& footer) {
    footer.schema[0].__set_num_children(2);
    footer.schema.push_back(PageType("flat", format::Type::INT32));
    footer.column_orders.push_back(footer.column_orders[0]);
    auto& columns = footer.row_groups[0].columns;
    columns.push_back(columns[0]);
    columns[1].meta_data.__set_path_in_schema({"flat"});
    columns[1].meta_data.__set_data_page_offset(static_cast<int64_t>(4 + mixed.size()));
    for (const auto& [column, bytes] : {std::pair{0, mixed.size()}, {1, flat.size()}}) {
      columns[static_cast<size_t>(column)].meta_data.__set_codec(Codec::BROTLI);
      columns[static_cast<size_t>(column)].meta_data.__set_total_compressed_size(static_cast<int64_t>(bytes));
    }
  });
  const GiveWayAtOnce give_way;
  const auto runtime = MakeTestRuntime({.cpu_threads = 1, .io_threads = 1});
  Session session(runtime), other(runtime);
  const auto peak = [&] {
    // With more memory, the scan would read all of `mixed` at once.
    const auto table = ScanParquet(session, {InMemory(file)}).Collect({.memory_limit = 8 << 20, .max_contexts = 1, .profile = true});
    CHECK(table.num_rows() == kRows);
    return table.profile()->peak_working_bytes;
  };
  const auto alone = peak();
  std::atomic<bool> stop{false};
  const auto busy = quixote::detail::RuntimeAccess::Start(other, [&](quixote::detail::QueryState&, size_t) {
    return stop ? quixote::detail::InvokeResult::Finished : quixote::detail::InvokeResult::Ready;
  }, 1 << 10, {}, 1);
  const auto shared = peak();
  stop = true;
  busy->Wait();
  CHECK(shared < alone + (200 << 10));  // The page of `mixed` and its window would add more than 400 KiB.
}

// A Parquet sink sizes its own memory from this bound. Each scan context can
// hold one window, whatever the number of row groups in flight.
void SinkBound(const std::filesystem::path& fixtures) {
  using namespace quixote::detail;
  auto bound = [&](const char* name) {
    auto plan = parquet_scan::MakeScan(parquet_scan::OpenFile((fixtures / name).string()), std::make_shared<MemoryLedger>());
    const auto result = plan->SinkBound({.filtering = false, .filters = {}, .outputs = {0, 1}}, 4, 4097, 1 << 30);
    CHECK(result);
    return result->working_bytes;
  };
  const auto window = parquet_brotli::WorkspaceBound(1024);  // The least it can be.
  const auto zstd = bound("arrow-v2-zstd.parquet"), brotli = bound("arrow-v2-brotli.parquet");
  CHECK(brotli >= zstd + 4 * window && brotli < zstd + 5 * window);
}

// Damage each part of a file that pyarrow wrote, including page headers. A scan
// either reports a corrupt file or returns every row, and then holds no memory.
void DamagedFile(const std::filesystem::path& source) {
  std::ifstream input(source, std::ios::binary);
  const std::string original(std::istreambuf_iterator<char>(input), {});
  CHECK(original.size() > 8);
  uint32_t footer = 0;
  for (int i = 0; i < 4; ++i) footer |= uint32_t(uint8_t(original[original.size() - 8 + i])) << (8 * i);
  const size_t pages_end = original.size() - 8 - footer;

  char pattern[] = "quixote-brotli-XXXXXX";
  CHECK(mkdtemp(pattern));
  struct Cleanup {
    std::filesystem::path dir;
    ~Cleanup() { std::filesystem::remove_all(dir); }
  } cleanup{pattern};
  const auto path = cleanup.dir / "damaged.parquet";
  auto runtime = MakeTestRuntime({1, 1, 32 << 20});
  Session session(runtime, 8 << 20);
  size_t rejected = 0;
  for (size_t pos = 4; pos < pages_end; pos += 41) {
    auto damaged = original;
    damaged[pos] ^= 1 << (pos % 8);
    std::ofstream(path, std::ios::binary | std::ios::trunc).write(damaged.data(), damaged.size());
    try {
      CHECK(ScanParquet(session, path.string()).Collect().num_rows() == 4097);
    } catch (const EngineError& error) {
      // A damaged header can also name an encoding or a size that no scan accepts.
      CHECK(error.code() != ErrorCode::Internal && error.code() != ErrorCode::IO);
      ++rejected;
    }
    CHECK(runtime->stats().working_live_bytes == 0);
  }
  CHECK(rejected >= 50);
}
}  // namespace

int main(int argc, char** argv) {
  CHECK(argc == 2);
  ValidStreams();
  CorruptStreams();
  BoundedSteps();
  FailedAllocations();
  AbandonedPages();
  ColumnPages();
  OneWindowAtATime();
  SinkBound(argv[1]);
  for (const char* name : {"arrow-v1-brotli.parquet", "arrow-v2-brotli.parquet"})
    DamagedFile(std::filesystem::path(argv[1]) / name);
}
