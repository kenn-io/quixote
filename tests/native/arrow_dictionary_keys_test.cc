// SPDX-License-Identifier: MIT
// Groups random Arrow streams and tables by text columns with dictionaries, on several threads. The memory of a batch is
// overwritten and freed when it is released, so a thread that still reads it gives a wrong answer or a report of a sanitizer.
//
//     arrow_dictionary_keys_test [SEED [TURNS [THREADS]]]
#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "check.h"
#include "interchange/internal.h"
#include "interchange/table_scan.h"
#include "join.h"
#include "pipeline.h"
#include "quixote/error.h"
#include "quixote/interchange.h"
#include "runtime_factory.h"
#include "string_ops_view.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
using Text = std::optional<std::string>;
using Groups = std::map<Text, int64_t>;

class Random {
 public:
  explicit Random(uint64_t seed) : bits_(seed) {}
  size_t Below(size_t n) { return bits_() % n; }
  bool OneIn(size_t n) { return !Below(n); }

 private:
  std::mt19937_64 bits_;
};

// The memory of a dictionary, and what its entries mean. A damaged one has an offset that is wrong for two entries.
struct Words {
  std::vector<int32_t> offsets{0};
  std::string bytes;
  std::vector<uint8_t> valid;
  bool has_nulls = false;
  std::vector<Text> values;
  std::vector<bool> damaged;
  ~Words() {
    std::ranges::fill(offsets, -7);
    std::ranges::fill(bytes, '#');
  }
};

std::shared_ptr<const Words> MakeWords(Random& random, bool damage) {
  auto words = std::make_shared<Words>();
  // Many have the same size, so that one can get the address of an earlier one.
  const bool same_size = !random.OneIn(3);
  const size_t entries = same_size ? 50 : random.OneIn(5) ? 1000 + random.Below(20'000) : 1 + random.Below(40);
  const auto letter = static_cast<char>('a' + random.Below(26));
  words->has_nulls = random.OneIn(3);
  words->valid.assign(entries / 8 + 1, 0);
  for (size_t i = 0; i < entries; ++i) {
    std::string text;
    if (same_size) text = {letter, static_cast<char>('a' + i / 10), static_cast<char>('0' + i % 10)};
    else if (!random.OneIn(9)) text = "w" + std::to_string(random.Below(entries));
    words->bytes += text;
    words->offsets.push_back(static_cast<int32_t>(words->bytes.size()));
    const bool present = !words->has_nulls || !random.OneIn(5);
    if (present) words->valid[i / 8] |= static_cast<uint8_t>(1u << (i % 8));
    words->values.push_back(present ? Text(text) : Text());
  }
  words->damaged.assign(entries, false);
  if (damage && entries > 1) {
    const auto at = 1 + random.Below(entries - 1);
    words->offsets[at] = random.OneIn(2) ? -5 : 1 << 30;
    words->damaged[at] = words->damaged[at - 1] = true;
  }
  return words;
}

// How many batches nobody has released.
std::atomic<int> kept{0};

struct RowBatch {
  RowBatch() { ++kept; }
  RowBatch(const RowBatch&) = delete;
  ~RowBatch() {
    std::ranges::fill(numbers, -9);
    std::ranges::fill(values, -9);
    --kept;
  }
  // As a batch of the C interface that owns this one.
  static ArrowArray Export(std::unique_ptr<RowBatch> batch) {
    auto& b = *batch;
    const auto part = [](ArrowArray* array) { array->release = nullptr; };
    const auto rows = static_cast<int64_t>(b.numbers.size());
    b.word_buffers = {b.words->has_nulls ? b.words->valid.data() : nullptr, b.words->offsets.data(), b.words->bytes.data()};
    b.key_buffers = {b.valid.empty() ? nullptr : b.valid.data(), b.numbers.data()};
    b.value_buffers = {nullptr, b.values.data()};
    b.entries = {static_cast<int64_t>(b.words->values.size()), b.words->has_nulls ? -1 : 0, 0, 3, 0, b.word_buffers.data(), nullptr, nullptr, part, nullptr};
    b.key = {rows, b.valid.empty() ? 0 : -1, 0, 2, 0, b.key_buffers.data(), nullptr, &b.entries, part, nullptr};
    b.value = {rows, 0, 0, 2, 0, b.value_buffers.data(), nullptr, nullptr, part, nullptr};
    b.children = {&b.key, &b.value};
    return {rows, 0, 0, 1, 2, &b.none, b.children.data(), nullptr, [](ArrowArray* array) {
              delete static_cast<RowBatch*>(array->private_data);
              array->release = nullptr;
            }, batch.release()};
  }
  std::shared_ptr<const Words> words;
  std::vector<int32_t> numbers;
  std::vector<int64_t> values;
  std::vector<uint8_t> valid;  // Empty if no number is NULL.

 private:
  const void* none = nullptr;
  std::array<const void*, 3> word_buffers{};
  std::array<const void*, 2> key_buffers{}, value_buffers{};
  ArrowArray entries{}, key{}, value{};
  std::array<ArrowArray*, 2> children{};
};

void FreeSchema(ArrowSchema* schema) { schema->release = nullptr; }
ArrowSchema text_field{"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, FreeSchema, nullptr};
ArrowSchema key_field{"i", "k", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, &text_field, FreeSchema, nullptr};
ArrowSchema value_field{"l", "v", nullptr, 0, 0, nullptr, nullptr, FreeSchema, nullptr};
ArrowSchema* row_fields[] = {&key_field, &value_field};
const ArrowSchema row_schema{"+s", "", nullptr, 0, 2, row_fields, nullptr, FreeSchema, nullptr};

struct Input {
  std::vector<std::unique_ptr<RowBatch>> batches;
  Groups rows;             // How many rows each text has.
  int64_t all = 0;
  bool damaged = false;    // Some row names an entry that does not exist or is damaged.
};

Input MakeInput(Random& random, bool damage) {
  Input input;
  // Several threads share a batch of a table from 32,768 rows on.
  const bool large = random.OneIn(5);
  const size_t batches = 1 + random.Below(large ? 3 : 25), rows = large ? 30'000 + random.Below(50'000) : 1 + random.Below(2000);
  const size_t damaged_batch = damage ? random.Below(batches) : batches;
  auto words = MakeWords(random, false);
  for (size_t b = 0; b < batches; ++b) {
    if (random.OneIn(5)) words = MakeWords(random, false);
    if (b == damaged_batch && random.OneIn(2)) words = MakeWords(random, true);
    auto batch = std::make_unique<RowBatch>();
    batch->words = words;
    const auto entries = words->values.size();
    const bool has_nulls = random.OneIn(3);
    if (has_nulls) batch->valid.assign(rows / 8 + 1, 0);
    for (size_t i = 0; i < rows; ++i) {
      const bool present = !has_nulls || !random.OneIn(6);
      auto number = static_cast<int32_t>(random.Below(entries));
      if (!present && random.OneIn(2)) number = -1 - number;  // Nobody may look at it.
      if (present && b == damaged_batch && random.OneIn(2 * rows)) number = static_cast<int32_t>(entries + random.Below(3));
      if (has_nulls && present) batch->valid[i / 8] |= static_cast<uint8_t>(1u << (i % 8));
      batch->numbers.push_back(number);
      batch->values.push_back(static_cast<int64_t>(i));
      ++input.all;
      const auto entry = static_cast<size_t>(number);
      if (!present) ++input.rows[{}];
      else if (entry >= entries || (words->damaged[entry] && words->values[entry])) input.damaged = true;
      else ++input.rows[words->values[entry]];
    }
    input.batches.push_back(std::move(batch));
  }
  return input;
}

struct Producer {
  std::vector<std::unique_ptr<RowBatch>> batches;
  size_t next = 0, cancel_at = SIZE_MAX;
  Session* session = nullptr;
  // The texts get their memory with the first batch that has them, and lose it with the last.
  std::shared_ptr<const Words> source;
  std::weak_ptr<const Words> placed;
};

ArrowArrayStream Stream(std::unique_ptr<Producer> producer) {
  return {[](ArrowArrayStream*, ArrowSchema* out) { *out = row_schema; return 0; },
          [](ArrowArrayStream* stream, ArrowArray* out) {
            auto& p = *static_cast<Producer*>(stream->private_data);
            *out = {};
            if (p.next == p.cancel_at) p.session->Cancel();
            if (p.next == p.batches.size()) return 0;
            auto batch = std::move(p.batches[p.next++]);
            auto words = batch->words == p.source ? p.placed.lock() : nullptr;
            if (!words) {
              p.source = batch->words;
              words = std::make_shared<Words>(*p.source);
              p.placed = words;
            }
            batch->words = std::move(words);
            *out = RowBatch::Export(std::move(batch));
            return 0;
          },
          [](ArrowArrayStream*) -> const char* { return nullptr; },
          [](ArrowArrayStream* stream) {
            delete static_cast<Producer*>(stream->private_data);
            stream->release = nullptr;
          },
          producer.release()};
}

Query OverStream(const Session& session, std::unique_ptr<Producer> producer) {
  auto input = Stream(std::move(producer));
  const auto whole = ImportStream(&input);
  return session.FromSource(whole->schema(), [whole](const ScanRequest& request) { return interop::SelectColumns(whole, request.columns); });
}

Query OverTable(const Session& session, Input& input) {
  auto batches = std::make_shared<interop::ForeignBatches>();
  batches->schema.value = row_schema;
  for (auto& batch : input.batches) batches->arrays.push_back(RowBatch::Export(std::move(batch)));
  auto table = std::make_shared<interop::TableInMemory>();
  table->schema = {{{"k", Type::Utf8, true}, {"v", Type::Int64, false}}};
  table->rows = static_cast<uint64_t>(input.all);
  // One query reads it once, and then nobody else has the batches.
  table->open = [batches = std::move(batches)](std::span<const size_t> columns) mutable {
    batches->places = {columns.begin(), columns.end()};
    return std::shared_ptr<const interop::ForeignBatches>(std::exchange(batches, nullptr));
  };
  return interop::ScanTable(session, std::move(table));
}

Groups Read(const Table& table) {
  Groups out;
  for (const auto& batch : table.batches()) {
    const StringColumnView keys(Columns(batch)[0]);
    const auto& counts = Columns(batch)[1];
    for (uint64_t row = 0; row < batch.num_rows(); ++row) {
      int64_t count;
      std::memcpy(&count, counts.values.data() + (counts.offset + row) * sizeof(count), sizeof(count));
      const auto key = keys.Get(row);
      out[key ? Text(*key) : Text()] += count;
    }
  }
  return out;
}

int64_t Number(const Batch& batch, size_t column) {
  const auto& values = Columns(batch)[column];
  int64_t out;
  std::memcpy(&out, values.values.data() + values.offset * sizeof(out), sizeof(out));
  return out;
}

void Turn(uint64_t seed, const std::shared_ptr<Runtime>& runtime) {
  Random random(seed);
  enum class End { Usual, Damage, Cancel, Limit };
  const auto end = static_cast<End>(random.OneIn(2) ? 0 : 1 + random.Below(3));
  const bool table = random.OneIn(2);
  auto input = MakeInput(random, end == End::Damage);
  std::optional<ErrorCode> failed;
  {
    Session session(runtime, 256 << 20);
    std::optional<Query> query;
    if (table) {
      query = OverTable(session, input);
    } else {
      auto producer = std::make_unique<Producer>();
      producer->session = &session;
      if (end == End::Cancel) producer->cancel_at = random.Below(input.batches.size());
      producer->batches = std::move(input.batches);
      query = OverStream(session, std::move(producer));
    }
    auto want = input.rows;
    try {
      const auto way = random.Below(6);
      if (end == End::Limit) {
        (void)query->GroupBy({Col("k")}, {CountRows().Alias("n")}).Limit(2).Collect();
      } else if (way == 0) {
        const auto result = query->Select({Col("k").CountDistinct().Alias("d"), CountRows().Alias("n")}).Collect();
        want.erase(Text());
        if (!input.damaged) CHECK(Number(result.batches()[0], 0) == std::ssize(want) && Number(result.batches()[0], 1) == input.all);
      } else if (way == 5 && end != End::Cancel) {
        // No column at all.
        const bool passes = random.OneIn(2);
        const auto result = query->Filter(Lit(passes)).Select({CountRows().Alias("n")}).Collect();
        CHECK(Number(result.batches()[0], 0) == (passes ? input.all : 0));
        input.damaged = false;  // Nobody has looked.
      } else {
        auto rows = *query;
        // Conditions that need only the numbers, and one that needs the texts.
        if (way == 1) rows = rows.Filter(Col("k").NotEqual(Lit("ab1")));
        if (way == 2) rows = rows.Filter(Col("k").IsNotNull());
        if (way == 3) rows = rows.Filter(Col("k").StartsWith("w1"));
        std::erase_if(want, [&](const auto& group) {
          const auto& key = group.first;
          return (way == 1 && (!key || *key == "ab1")) || (way == 2 && !key) || (way == 3 && (!key || !key->starts_with("w1")));
        });
        const auto got = random.OneIn(3) ? rows.GroupBy({Col("k")}, {CountRows().Alias("n"), Col("v").Max().Alias("m")}).Collect()
                                         : rows.GroupBy({Col("k")}, {CountRows().Alias("n")}).Collect();
        if (!input.damaged) CHECK(Read(got) == want);
      }
    } catch (const EngineError& error) { failed = error.code(); }
  }
  if (end == End::Cancel && !table) CHECK(failed == ErrorCode::Cancelled);
  else if (end == End::Limit) CHECK(!failed);
  else CHECK(failed == (input.damaged ? std::optional(ErrorCode::Invalid) : std::nullopt));
}
void JoinMalformedUnusedDictionaryEntry(const std::shared_ptr<Runtime>& runtime) {
  // Unreferenced dictionary entry 2 has a falling offset while > 2,048 rows reference only valid entries 0 and 1.
  // DictProbeCache must detect the invalid offsets before hashing unused entries and fall back to ProbeDictDirect.
  std::string dict_bytes = "hitmissbadtail";
  std::vector<int32_t> dict_offsets{0, 3, 7, 6, 14};  // Entry 2 falls from 7 -> 6; never referenced.
  constexpr int64_t kChunk = 2000;
  std::vector<int64_t> ids0(kChunk), ids1(kChunk);
  std::vector<int32_t> codes0(kChunk), codes1(kChunk);
  for (int64_t i = 0; i < kChunk; ++i) {
    ids0[i] = i;
    codes0[i] = static_cast<int32_t>(i % 2);
    ids1[i] = kChunk + i;
    codes1[i] = static_cast<int32_t>((kChunk + i) % 2);
  }
  auto drop_a = [](ArrowArray* a) { a->release = nullptr; };
  auto drop_s = [](ArrowSchema* s) { s->release = nullptr; };
  const void* dbufs[3] = {nullptr, dict_offsets.data(), dict_bytes.data()};
  const void* id0_bufs[2] = {nullptr, ids0.data()};
  const void* id1_bufs[2] = {nullptr, ids1.data()};
  const void* c0_bufs[2] = {nullptr, codes0.data()};
  const void* c1_bufs[2] = {nullptr, codes1.data()};
  const void* rbufs[1] = {nullptr};
  ArrowSchema ds{"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
  ArrowSchema ids_s{"l", "id", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
  ArrowSchema ks{"i", "k", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, &ds, drop_s, nullptr};
  ArrowSchema* fps[2] = {&ids_s, &ks};
  ArrowSchema rs{"+s", "", nullptr, 0, 2, fps, nullptr, drop_s, nullptr};
  ArrowArray da0{4, 0, 0, 3, 0, dbufs, nullptr, nullptr, drop_a, nullptr};
  ArrowArray da1{4, 0, 0, 3, 0, dbufs, nullptr, nullptr, drop_a, nullptr};
  ArrowArray id_a0{kChunk, 0, 0, 2, 0, id0_bufs, nullptr, nullptr, drop_a, nullptr};
  ArrowArray id_a1{kChunk, 0, 0, 2, 0, id1_bufs, nullptr, nullptr, drop_a, nullptr};
  ArrowArray k_a0{kChunk, 0, 0, 2, 0, c0_bufs, nullptr, &da0, drop_a, nullptr};
  ArrowArray k_a1{kChunk, 0, 0, 2, 0, c1_bufs, nullptr, &da1, drop_a, nullptr};
  ArrowArray* ch0[2] = {&id_a0, &k_a0};
  ArrowArray* ch1[2] = {&id_a1, &k_a1};
  ArrowArray root0{kChunk, 0, 0, 1, 2, rbufs, ch0, nullptr, drop_a, nullptr};
  ArrowArray root1{kChunk, 0, 0, 1, 2, rbufs, ch1, nullptr, drop_a, nullptr};
  auto table = std::make_shared<interop::TableInMemory>();
  table->schema = {{Field{"id", Type::Int64, true, {}}, Field{"k", Type::Utf8, true, {}}}, {}};
  table->rows = 2 * kChunk;
  table->open = [&](std::span<const size_t> cols) {
    auto out = std::make_shared<interop::ForeignBatches>();
    out->places = {cols.begin(), cols.end()};
    out->schema.value = rs;
    out->arrays.push_back(root0);
    out->arrays.push_back(root1);
    return out;
  };
  table->look = [open = table->open](std::span<const size_t> cols, std::span<const uint64_t>, uint64_t) { return open(cols); };

  Session session(runtime, 128 << 20);
  session.RegisterQuery("l", interop::ScanTable(session, table));
  session.RegisterQuery("r", session.Sql("SELECT 'hit'::VARCHAR AS k, 7::BIGINT AS w"));
  const auto res = session.Sql("SELECT count(*) AS n, sum(r.w)::BIGINT AS s FROM l JOIN r ON l.k = r.k").Collect();
  CHECK(res.num_rows() == 1);
  const auto cols = Columns(res.batches().front());
  CHECK(reinterpret_cast<const int64_t*>(cols[0].values.data())[cols[0].offset] == kChunk);
  CHECK(reinterpret_cast<const int64_t*>(cols[1].values.data())[cols[1].offset] == kChunk * 7);
}
void JoinDictCacheDroppedByAddSpare(const std::shared_ptr<Runtime>& runtime) {
  // Build a shared 16,384-entry dictionary (~66 KiB DictProbeCache, threshold = 16,384 rows).
  // Chunks 0..7 contain only non-matching keys (48,000 rows >> 16,384), so DictProbeCache always
  // allocates before any row reaches the downstream ORDER BY. Chunks 8..15 emit 24,000 matched rows
  // padded with 400 bytes each (~10 MiB > 4 MiB limit), so a worker thread's allocation inside the
  // sort exhausts the query budget and fires BudgetState::AddSpare -> BuildStore::DropDictCaches()
  // concurrently with probing.
  constexpr int kDict = 16384;
  constexpr int64_t kChunks = 16, kChunkRows = 6000;
  constexpr int64_t kTotal = kChunks * kChunkRows;
  std::string dict_bytes;
  std::vector<int32_t> dict_offsets{0};
  for (int i = 0; i < kDict; ++i) {
    dict_bytes.append("k_" + std::to_string(i));
    dict_offsets.push_back(static_cast<int32_t>(dict_bytes.size()));
  }
  struct ChunkData {
    std::vector<int64_t> ids;
    std::vector<int32_t> codes;
    const void* id_bufs[2];
    const void* code_bufs[2];
    const void* root_bufs[1];
    ArrowArray dict_arr{}, id_arr{}, code_arr{}, root_arr{};
    ArrowArray* children[2];
  };
  auto drop_a = [](ArrowArray* a) { a->release = nullptr; };
  auto drop_s = [](ArrowSchema* s) { s->release = nullptr; };
  const void* dbufs[3] = {nullptr, dict_offsets.data(), dict_bytes.data()};
  std::vector<std::unique_ptr<ChunkData>> chunks;
  chunks.reserve(kChunks);
  for (int64_t c = 0; c < kChunks; ++c) {
    auto ch = std::make_unique<ChunkData>();
    ch->ids.resize(kChunkRows);
    ch->codes.resize(kChunkRows);
    for (int64_t i = 0; i < kChunkRows; ++i) {
      const int64_t row = c * kChunkRows + i;
      ch->ids[i] = row;
      if (c < 8 || (i & 1) != 0) {
        ch->codes[i] = 2048 + static_cast<int32_t>(row % (kDict - 2048));
      } else {
        ch->codes[i] = static_cast<int32_t>((row / 2) % 2048);
      }
    }
    ch->id_bufs[0] = nullptr;
    ch->id_bufs[1] = ch->ids.data();
    ch->code_bufs[0] = nullptr;
    ch->code_bufs[1] = ch->codes.data();
    ch->root_bufs[0] = nullptr;
    ch->dict_arr = {kDict, 0, 0, 3, 0, dbufs, nullptr, nullptr, drop_a, nullptr};
    ch->id_arr = {kChunkRows, 0, 0, 2, 0, ch->id_bufs, nullptr, nullptr, drop_a, nullptr};
    ch->code_arr = {kChunkRows, 0, 0, 2, 0, ch->code_bufs, nullptr, &ch->dict_arr, drop_a, nullptr};
    ch->children[0] = &ch->id_arr;
    ch->children[1] = &ch->code_arr;
    ch->root_arr = {kChunkRows, 0, 0, 1, 2, ch->root_bufs, ch->children, nullptr, drop_a, nullptr};
    chunks.push_back(std::move(ch));
  }
  ArrowSchema ds{"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
  ArrowSchema ids_s{"l", "id", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, drop_s, nullptr};
  ArrowSchema ks{"i", "k", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, &ds, drop_s, nullptr};
  ArrowSchema* fps[2] = {&ids_s, &ks};
  ArrowSchema rs{"+s", "", nullptr, 0, 2, fps, nullptr, drop_s, nullptr};

  auto left_table = std::make_shared<interop::TableInMemory>();
  left_table->schema = {{Field{"id", Type::Int64, true, {}}, Field{"k", Type::Utf8, true, {}}}, {}};
  left_table->rows = static_cast<uint64_t>(kTotal);
  left_table->open = [&](std::span<const size_t> cols) {
    auto out = std::make_shared<interop::ForeignBatches>();
    out->places = {cols.begin(), cols.end()};
    out->schema.value = rs;
    for (const auto& ch : chunks) out->arrays.push_back(ch->root_arr);
    return out;
  };
  left_table->look = [open = left_table->open](std::span<const size_t> cols, std::span<const uint64_t>, uint64_t) { return open(cols); };

  // 2,048 build keys: build side takes < 256 KiB, leaving > 3.7 MiB free under a 4 MiB limit
  // so free/16 (~230 KiB) comfortably allows the ~66 KiB DictProbeCache to allocate on chunks 0..7.
  const std::string right_sql = "SELECT 'k_' || CAST(x AS VARCHAR) AS k, x AS w FROM generate_series(0, 2047) AS t(x)";

  // 1. Reference answer with plenty of memory: confirms cache allocates and counts exact matches.
  PartLimits().dict_caches_allocated.store(0, std::memory_order_relaxed);
  PartLimits().dict_caches_dropped.store(0, std::memory_order_relaxed);
  Session ref_sess(runtime, 64 << 20);
  ref_sess.RegisterQuery("l", interop::ScanTable(ref_sess, left_table));
  ref_sess.RegisterQuery("r", ref_sess.Sql(right_sql));
  const auto ref_join = ref_sess.Sql("SELECT count(*) AS n FROM l JOIN r ON l.k = r.k").Collect();
  const int64_t expected_matches = reinterpret_cast<const int64_t*>(Columns(ref_join.batches().front())[0].values.data())[0];
  CHECK(expected_matches == 24000);
  CHECK(PartLimits().dict_caches_allocated.load(std::memory_order_relaxed) > 0);
  CHECK(PartLimits().dict_caches_dropped.load(std::memory_order_relaxed) == 0);

  // 2. Tight 4 MiB limit with downstream ORDER BY on 24,000 rows x ~400 B (~10 MiB):
  // DictProbeCache allocates during chunks 0..7, then the downstream sort exhausts the budget on
  // a worker thread during chunks 8..15 and triggers BudgetState::AddSpare -> BuildStore::DropDictCaches().
  PartLimits().dict_caches_allocated.store(0, std::memory_order_relaxed);
  PartLimits().dict_caches_dropped.store(0, std::memory_order_relaxed);
  Session tight(runtime, 4 << 20);
  tight.RegisterQuery("l", interop::ScanTable(tight, left_table));
  tight.RegisterQuery("r", tight.Sql(right_sql));
  try {
    auto res = tight.Sql("SELECT l.id, r.w, l.k || repeat('x', 400) AS pad FROM l JOIN r ON l.k = r.k ORDER BY l.id").Collect();
    CHECK(res.num_rows() == static_cast<uint64_t>(expected_matches));
  } catch (const EngineError& e) {
    CHECK(e.code() == ErrorCode::ResourceLimit);
  }
  CHECK(PartLimits().dict_caches_allocated.load(std::memory_order_relaxed) > 0);
  CHECK(PartLimits().dict_caches_dropped.load(std::memory_order_relaxed) > 0);
}
}  // namespace

int main(int count, char** arguments) try {
  const auto argument = [&](int i, uint64_t usual) { return count > i ? std::stoull(arguments[i]) : usual; };
  const auto seed = argument(1, 1), turns = argument(2, 150), threads = argument(3, 8);
  {
    const auto runtime = MakeTestRuntime({4, 1, 256 << 20});
    JoinMalformedUnusedDictionaryEntry(runtime);
    JoinDictCacheDroppedByAddSpare(runtime);
    runtime->Close();
  }
  for (uint64_t turn = seed; turn < seed + turns; ++turn) {
    try {
      const auto runtime = MakeTestRuntime({static_cast<uint32_t>(threads), 1, 1ull << 30});
      Turn(turn, runtime);
      runtime->Close();
      CHECK(kept == 0);
    } catch (...) {
      std::cerr << "Try it again with: arrow_dictionary_keys_test " << turn << " 1 " << threads << "\n";
      throw;
    }
  }
  std::cout << turns << " turns\n";
} catch (const std::exception& error) {
  std::cerr << error.what() << "\n";
  return 1;
}
