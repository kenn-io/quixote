// SPDX-License-Identifier: MIT
#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "batch.h"
#include "check.h"
#include "expression.h"
#include "interchange/table_scan.h"
#include "memory.h"
#include "pipeline.h"
#include "profile.h"
#include "query.h"
#include "shared_subplan.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/runtime.h"
#include "radix_group.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "string_ops_view.h"
#include "test_platform.h"

namespace {
using namespace quixote;
namespace detail = quixote::detail;
namespace interop = quixote::detail::interop;

struct MinEntriesGuard {
  explicit MinEntriesGuard(size_t v) : prev(detail::DirectDictMinEntries().exchange(v)) {}
  ~MinEntriesGuard() { detail::DirectDictMinEntries().store(prev); }
  size_t prev;
};

struct CounterBiasGuard {
  explicit CounterBiasGuard(uint32_t v) : prev(detail::DirectDictCounterBias().exchange(v)) {}
  ~CounterBiasGuard() { detail::DirectDictCounterBias().store(prev); }
  uint32_t prev;
};

struct SpillSliceGuard {
  explicit SpillSliceGuard(size_t v) : prev(detail::DirectDictSpillSliceRows().exchange(v)) {}
  ~SpillSliceGuard() { detail::DirectDictSpillSliceRows().store(prev); }
  size_t prev;
};

struct DictStrings {
  std::vector<int32_t> offsets{0};
  std::string data;
  std::vector<uint8_t> validity;
  bool has_nulls = false;
  int64_t length = 0;

  void Add(std::optional<std::string_view> value) {
    if (!value) {
      if (!has_nulls) {
        has_nulls = true;
        validity.assign(static_cast<size_t>((length + 7) / 8 + 1), 0xff);
      }
      if (validity.size() <= static_cast<size_t>(length / 8)) validity.push_back(0xff);
      validity[static_cast<size_t>(length / 8)] &= static_cast<uint8_t>(~(1u << (length % 8)));
      offsets.push_back(static_cast<int32_t>(data.size()));
    } else {
      if (has_nulls) {
        if (validity.size() <= static_cast<size_t>(length / 8)) validity.push_back(0xff);
        validity[static_cast<size_t>(length / 8)] |= static_cast<uint8_t>(1u << (length % 8));
      }
      data.append(*value);
      offsets.push_back(static_cast<int32_t>(data.size()));
    }
    ++length;
  }

  void ExportTo(ArrowArray& out, std::shared_ptr<const DictStrings> keep) const {
    struct Holder {
      std::shared_ptr<const DictStrings> dict;
      const void* buffers[3]{};
    };
    auto* h = new Holder{std::move(keep)};
    h->buffers[0] = h->dict->has_nulls ? h->dict->validity.data() : nullptr;
    h->buffers[1] = h->dict->offsets.data();
    h->buffers[2] = h->dict->data.data();
    out = {};
    out.length = h->dict->length;
    out.null_count = h->dict->has_nulls ? -1 : 0;
    out.n_buffers = 3;
    out.buffers = h->buffers;
    out.private_data = h;
    out.release = [](ArrowArray* a) {
      delete static_cast<Holder*>(a->private_data);
      a->release = nullptr;
    };
  }
};

struct ChunkSpec {
  std::shared_ptr<const DictStrings> dict;
  std::vector<int32_t> codes;
  std::vector<uint8_t> code_valid;
  bool unaligned = false;
  std::shared_ptr<const DictStrings> dict2;
  std::vector<int32_t> codes2;
  std::vector<int64_t> values;
};

ArrowSchema MakeSchema(bool with_second_dict) {
  struct SchemaHolder {
    ArrowSchema dict_val{};
    ArrowSchema dict_val2{};
    ArrowSchema col0{};
    ArrowSchema col1{};
    ArrowSchema col2{};
    ArrowSchema* children[3]{};
  };
  auto* h = new SchemaHolder();
  h->dict_val.format = "u";
  h->dict_val.name = "";
  h->dict_val.flags = ARROW_FLAG_NULLABLE;
  h->dict_val.release = [](ArrowSchema* s) { s->release = nullptr; };

  h->col0.format = "i";
  h->col0.name = "k";
  h->col0.flags = ARROW_FLAG_NULLABLE;
  h->col0.dictionary = &h->dict_val;
  h->col0.release = [](ArrowSchema* s) { s->release = nullptr; };

  h->col1.format = "l";
  h->col1.name = "v";
  h->col1.flags = 0;
  h->col1.release = [](ArrowSchema* s) { s->release = nullptr; };

  h->children[0] = &h->col0;
  h->children[1] = &h->col1;

  if (with_second_dict) {
    h->dict_val2.format = "u";
    h->dict_val2.name = "";
    h->dict_val2.flags = ARROW_FLAG_NULLABLE;
    h->dict_val2.release = [](ArrowSchema* s) { s->release = nullptr; };

    h->col2.format = "i";
    h->col2.name = "k2";
    h->col2.flags = ARROW_FLAG_NULLABLE;
    h->col2.dictionary = &h->dict_val2;
    h->col2.release = [](ArrowSchema* s) { s->release = nullptr; };
    h->children[2] = &h->col2;
  }

  ArrowSchema root{};
  root.format = "+s";
  root.name = "";
  root.n_children = with_second_dict ? 3 : 2;
  root.children = h->children;
  root.private_data = h;
  root.release = [](ArrowSchema* s) {
    delete static_cast<SchemaHolder*>(s->private_data);
    s->release = nullptr;
  };
  return root;
}

ArrowArray MakeChunkArray(const ChunkSpec& spec, bool with_second_dict) {
  struct Holder {
    std::vector<uint8_t> raw_codes;
    std::vector<uint8_t> valid;
    std::vector<int32_t> codes2;
    std::vector<int64_t> values;
    ArrowArray dict_arr{};
    ArrowArray dict_arr2{};
    ArrowArray col0{};
    ArrowArray col1{};
    ArrowArray col2{};
    const void* b0[2]{};
    const void* b1[2]{};
    const void* b2[2]{};
    const void* root_b[1]{nullptr};
    ArrowArray* children[3]{};
  };
  auto* h = new Holder();
  const size_t pad = spec.unaligned ? 1 : 0;
  h->raw_codes.resize(pad + spec.codes.size() * sizeof(int32_t));
  if (!spec.codes.empty())
    std::memcpy(h->raw_codes.data() + pad, spec.codes.data(), spec.codes.size() * sizeof(int32_t));
  h->valid = spec.code_valid;
  h->values = spec.values;

  spec.dict->ExportTo(h->dict_arr, spec.dict);
  h->b0[0] = h->valid.empty() ? nullptr : h->valid.data();
  h->b0[1] = h->raw_codes.data() + pad;
  h->col0.length = static_cast<int64_t>(spec.codes.size());
  h->col0.null_count = h->valid.empty() ? 0 : -1;
  h->col0.n_buffers = 2;
  h->col0.buffers = h->b0;
  h->col0.dictionary = &h->dict_arr;
  h->col0.release = [](ArrowArray* a) {
    if (a->dictionary && a->dictionary->release) a->dictionary->release(a->dictionary);
    a->release = nullptr;
  };

  h->b1[0] = nullptr;
  h->b1[1] = h->values.data();
  h->col1.length = static_cast<int64_t>(h->values.size());
  h->col1.n_buffers = 2;
  h->col1.buffers = h->b1;
  h->col1.release = [](ArrowArray* a) { a->release = nullptr; };

  h->children[0] = &h->col0;
  h->children[1] = &h->col1;

  if (with_second_dict) {
    h->codes2 = spec.codes2;
    spec.dict2->ExportTo(h->dict_arr2, spec.dict2);
    h->b2[0] = nullptr;
    h->b2[1] = h->codes2.data();
    h->col2.length = static_cast<int64_t>(h->codes2.size());
    h->col2.n_buffers = 2;
    h->col2.buffers = h->b2;
    h->col2.dictionary = &h->dict_arr2;
    h->col2.release = [](ArrowArray* a) {
      if (a->dictionary && a->dictionary->release) a->dictionary->release(a->dictionary);
      a->release = nullptr;
    };
    h->children[2] = &h->col2;
  }

  ArrowArray root{};
  root.length = static_cast<int64_t>(spec.codes.size());
  root.n_buffers = 1;
  root.buffers = h->root_b;
  root.n_children = with_second_dict ? 3 : 2;
  root.children = h->children;
  root.private_data = h;
  root.release = [](ArrowArray* a) {
    auto* holder = static_cast<Holder*>(a->private_data);
    for (int64_t i = 0; i < a->n_children; ++i)
      if (a->children[i]->release) a->children[i]->release(a->children[i]);
    delete holder;
    a->release = nullptr;
  };
  return root;
}

Query MakeTableQuery(const Session& session, const std::vector<ChunkSpec>& chunks, bool with_second_dict = false) {
  auto table = std::make_shared<interop::TableInMemory>();
  std::vector<Field> fields{{"k", Type::Utf8, true}, {"v", Type::Int64, false}};
  if (with_second_dict) fields.push_back({"k2", Type::Utf8, true});
  table->schema = {std::move(fields)};
  uint64_t total = 0;
  for (const auto& c : chunks) total += c.codes.size();
  table->rows = total;
  table->open = [chunks, with_second_dict](std::span<const size_t> columns) {
    auto batches = std::make_shared<interop::ForeignBatches>();
    batches->schema.value = MakeSchema(with_second_dict);
    for (const auto& c : chunks) batches->arrays.push_back(MakeChunkArray(c, with_second_dict));
    batches->places.assign(columns.begin(), columns.end());
    return std::shared_ptr<const interop::ForeignBatches>(std::move(batches));
  };
  return interop::ScanTable(session, std::move(table));
}

bool HasProfilePhase(const Table& table, std::string_view name) {
  const auto profile = table.profile();
  if (!profile) return false;
  for (const auto& span : profile->spans) {
    if (span.name == name) return true;
  }
  return false;
}

std::map<std::optional<std::string>, std::pair<int64_t, int64_t>> ReadKeyCountSum(const Table& table) {
  std::map<std::optional<std::string>, std::pair<int64_t, int64_t>> out;
  for (const auto& batch : table.batches()) {
    const detail::StringColumnView keys(detail::Columns(batch)[0]);
    const auto& counts = detail::Columns(batch)[1];
    const auto& sums = detail::Columns(batch)[2];
    for (uint64_t r = 0; r < batch.num_rows(); ++r) {
      const auto k = keys.Get(r);
      std::optional<std::string> key = k ? std::optional<std::string>(*k) : std::nullopt;
      int64_t cnt = 0, sum = 0;
      std::memcpy(&cnt, counts.values.data() + (counts.offset + r) * sizeof(int64_t), sizeof(int64_t));
      std::memcpy(&sum, sums.values.data() + (sums.offset + r) * sizeof(int64_t), sizeof(int64_t));
      const auto [it, inserted] = out.emplace(std::move(key), std::pair{cnt, sum});
      CHECK(inserted);
    }
  }
  return out;
}

void TestSharedUniqueAndEmptyFilter() {
  MinEntriesGuard guard(128);
  auto dict = std::make_shared<DictStrings>();
  dict->Add(std::string_view(""));
  for (int i = 1; i < 300; ++i) dict->Add("key_" + std::to_string(i));

  std::vector<ChunkSpec> chunks(4);
  std::map<std::optional<std::string>, std::pair<int64_t, int64_t>> expected;
  std::map<std::optional<std::string>, std::pair<int64_t, int64_t>> expected_nonempty;
  for (size_t b = 0; b < chunks.size(); ++b) {
    chunks[b].dict = dict;
    chunks[b].unaligned = (b == 1);  // Exercise unaligned Arrow index buffer.
    for (int r = 0; r < 1000; ++r) {
      const int code = (static_cast<int>(b) * 1000 + r) % 300;
      const int64_t v = static_cast<int64_t>(b * 1000 + r);
      chunks[b].codes.push_back(code);
      chunks[b].values.push_back(v);
      const std::string s = code == 0 ? "" : "key_" + std::to_string(code);
      expected[s].first += 1;
      expected[s].second += v;
      if (!s.empty()) {
        expected_nonempty[s].first += 1;
        expected_nonempty[s].second += v;
      }
    }
  }

  const auto runtime = MakeTestRuntime(RuntimeOptions{.cpu_threads = 4, .io_threads = 1, .memory_limit = 256ULL << 20});
  Session session(runtime, 128ULL << 20);
  session.RegisterQuery("t", MakeTableQuery(session, chunks));
  const ExecutionOptions prof{.profile = true};

  const auto res = session.Sql("SELECT k, COUNT(*), SUM(v) FROM t GROUP BY k").Collect(prof);
  CHECK(HasProfilePhase(res, "GroupBy.DictCanon"));
  CHECK(ReadKeyCountSum(res) == expected);

  const auto filtered = session.Sql("SELECT k, COUNT(*), SUM(v) FROM t WHERE k <> '' GROUP BY k").Collect(prof);
  CHECK(HasProfilePhase(filtered, "GroupBy.DictCanon"));
  CHECK(ReadKeyCountSum(filtered) == expected_nonempty);

  const auto only_empty = session.Sql("SELECT k, COUNT(*), SUM(v) FROM t WHERE k = '' GROUP BY k").Collect(prof);
  const auto got_empty = ReadKeyCountSum(only_empty);
  CHECK(got_empty.size() == 1);
  CHECK(got_empty.at(std::string("")) == expected.at(std::string("")));

  // COUNT(DISTINCT k) exercises coded-text forwarding between stages.
  const auto cd = session.Sql("SELECT COUNT(DISTINCT k) FROM t").Collect(prof);
  int64_t distinct_cnt = 0;
  const auto& col = detail::Columns(cd.batches().front())[0];
  std::memcpy(&distinct_cnt, col.values.data() + col.offset * sizeof(int64_t), sizeof(int64_t));
  CHECK(distinct_cnt == 300);

  // Always-false and always-true filters.
  const auto none = session.Sql("SELECT k, COUNT(*), SUM(v) FROM t WHERE v < 0 GROUP BY k").Collect(prof);
  CHECK(none.num_rows() == 0);
  const auto all = session.Sql("SELECT k, COUNT(*), SUM(v) FROM t WHERE v >= 0 GROUP BY k").Collect(prof);
  CHECK(ReadKeyCountSum(all) == expected);

  // Text-requiring filter with coded-text output (hydrates coded key only for survivors).
  const auto lower_f = session.Sql("SELECT k, COUNT(*), SUM(v) FROM t WHERE lower(k) = 'key_42' GROUP BY k").Collect(prof);
  CHECK(!HasProfilePhase(lower_f, "GroupBy.DictCanon"));
  const auto got_lower = ReadKeyCountSum(lower_f);
  CHECK(got_lower.size() == 1);
  CHECK(got_lower.at(std::string("key_42")) == expected.at(std::string("key_42")));

  // Selective integer filter passing far fewer rows than dictionary entries skips canonicalization.
  const auto selective = session.Sql("SELECT k, COUNT(*), SUM(v) FROM t WHERE v < 50 GROUP BY k").Collect(prof);
  CHECK(!HasProfilePhase(selective, "GroupBy.DictCanon"));
  CHECK(selective.num_rows() == 50);
  runtime->Close();
}

void TestDuplicateDictAndNulls() {
  MinEntriesGuard guard(128);
  auto dict = std::make_shared<DictStrings>();
  // Duplicates (including two empty entries and a null dictionary entry).
  dict->Add(std::string_view(""));
  dict->Add(std::nullopt);
  dict->Add(std::string_view(""));
  for (int i = 0; i < 200; ++i) dict->Add("dup_" + std::to_string(i % 50));

  std::vector<ChunkSpec> chunks(4);
  std::map<std::optional<std::string>, std::pair<int64_t, int64_t>> expected;
  for (size_t b = 0; b < chunks.size(); ++b) {
    chunks[b].dict = dict;
    chunks[b].code_valid.assign((1000 + 7) / 8, 0xff);
    for (int r = 0; r < 1000; ++r) {
      const int idx = (static_cast<int>(b) * 1000 + r);
      const bool row_null = (idx % 17 == 0);
      const int code = row_null ? 0 : (idx % 203);
      const int64_t v = idx;
      chunks[b].codes.push_back(code);
      chunks[b].values.push_back(v);
      if (row_null) {
        chunks[b].code_valid[static_cast<size_t>(r / 8)] &= static_cast<uint8_t>(~(1u << (r % 8)));
        expected[std::nullopt].first += 1;
        expected[std::nullopt].second += v;
      } else if (code == 1) {
        // Dictionary entry 1 is NULL.
        expected[std::nullopt].first += 1;
        expected[std::nullopt].second += v;
      } else if (code == 0 || code == 2) {
        expected[std::string("")].first += 1;
        expected[std::string("")].second += v;
      } else {
        const std::string s = "dup_" + std::to_string((code - 3) % 50);
        expected[s].first += 1;
        expected[s].second += v;
      }
    }
  }

  const auto runtime = MakeTestRuntime(RuntimeOptions{.cpu_threads = 4, .io_threads = 1, .memory_limit = 256ULL << 20});
  Session session(runtime, 128ULL << 20);
  session.RegisterQuery("t", MakeTableQuery(session, chunks));
  const ExecutionOptions prof{.profile = true};
  const auto res = session.Sql("SELECT k, COUNT(*), SUM(v) FROM t GROUP BY k").Collect(prof);
  CHECK(HasProfilePhase(res, "GroupBy.DictCanon"));
  CHECK(ReadKeyCountSum(res) == expected);

  const auto cd = session.Sql("SELECT COUNT(DISTINCT k) FROM t").Collect(prof);
  int64_t distinct_cnt = 0;
  const auto& col = detail::Columns(cd.batches().front())[0];
  std::memcpy(&distinct_cnt, col.values.data() + col.offset * sizeof(int64_t), sizeof(int64_t));
  CHECK(distinct_cnt == 51);  // "" + dup_0..dup_49 (NULL excluded)
  runtime->Close();
}

void TestMultiKeyAndTopK() {
  MinEntriesGuard guard(128);
  auto dict1 = std::make_shared<DictStrings>();
  auto dict2 = std::make_shared<DictStrings>();
  for (int i = 0; i < 200; ++i) {
    dict1->Add("a_" + std::to_string(i % 150));  // With duplicates.
    dict2->Add("b_" + std::to_string(i));        // Unique.
  }

  std::vector<ChunkSpec> chunks(4);
  std::map<std::pair<std::string, std::string>, int64_t> expected;
  for (size_t b = 0; b < chunks.size(); ++b) {
    chunks[b].dict = dict1;
    chunks[b].dict2 = dict2;
    for (int r = 0; r < 800; ++r) {
      const int c1 = (static_cast<int>(b) * 800 + r) % 200;
      const int c2 = (static_cast<int>(b) * 13 + r * 7) % 200;
      chunks[b].codes.push_back(c1);
      chunks[b].codes2.push_back(c2);
      chunks[b].values.push_back(1);
      expected[{"a_" + std::to_string(c1 % 150), "b_" + std::to_string(c2)}] += 1;
    }
  }

  const auto runtime = MakeTestRuntime(RuntimeOptions{.cpu_threads = 4, .io_threads = 1, .memory_limit = 256ULL << 20});
  Session session(runtime, 128ULL << 20);
  session.RegisterQuery("t", MakeTableQuery(session, chunks, true));
  const ExecutionOptions prof{.profile = true};
  const auto res = session.Sql("SELECT k, k2, COUNT(*) AS n FROM t GROUP BY k, k2 ORDER BY n DESC, k ASC, k2 ASC LIMIT 10").Collect(prof);
  CHECK(HasProfilePhase(res, "GroupBy.DictCanon"));
  CHECK(res.num_rows() == 10);

  std::vector<std::tuple<int64_t, std::string, std::string>> sorted;
  for (const auto& [pair, cnt] : expected) sorted.emplace_back(-cnt, pair.first, pair.second);
  std::sort(sorted.begin(), sorted.end());

  size_t idx = 0;
  for (const auto& batch : res.batches()) {
    const detail::StringColumnView k1(detail::Columns(batch)[0]);
    const detail::StringColumnView k2(detail::Columns(batch)[1]);
    const auto& ns = detail::Columns(batch)[2];
    for (uint64_t r = 0; r < batch.num_rows(); ++r, ++idx) {
      int64_t cnt = 0;
      std::memcpy(&cnt, ns.values.data() + (ns.offset + r) * sizeof(int64_t), sizeof(int64_t));
      CHECK(-cnt == std::get<0>(sorted[idx]));
      CHECK(*k1.Get(r) == std::get<1>(sorted[idx]));
      CHECK(*k2.Get(r) == std::get<2>(sorted[idx]));
    }
  }
  runtime->Close();
}

// A key that is a number of a dictionary beside one whose texts are stored. When the limit has dropped most groups of a
// partition, those that are left move to new memory. A number must stay one of its dictionary then, and not be taken for the
// place of a stored text.
void TestCodedKeysBesideStoredTexts() {
  MinEntriesGuard guard(128);
  auto dict1 = std::make_shared<DictStrings>(), dict2 = std::make_shared<DictStrings>();
  for (int i = 0; i < 200; ++i) {
    dict1->Add("a_" + std::to_string(i));
    dict2->Add("b_" + std::to_string(i));
  }
  constexpr int kChunkRows = 2000;
  std::vector<ChunkSpec> chunks(4);
  using Group = std::array<std::string, 3>;  // As the keys k, k2 and s.
  std::map<Group, int64_t> all, without_k2;
  for (int b = 0; b < 4; ++b) {
    auto& chunk = chunks[b];
    chunk.dict = dict1;
    chunk.dict2 = dict2;
    chunk.code_valid.assign(kChunkRows / 8 + 1, 0);
    for (int r = 0; r < kChunkRows; ++r) {
      const int row = b * kChunkRows + r, c1 = row * 7 % 200, c2 = row * 13 % 200;
      const bool valid = row % 19 != 0;
      // Every 50th row belongs to one of a few groups.
      const int64_t v = row % 50 ? 1000 + row : row % 3;
      chunk.codes.push_back(row % 50 ? c1 : 5);
      chunk.codes2.push_back(row % 50 ? c2 : 6);
      if (valid) chunk.code_valid[r / 8] |= uint8_t(1 << r % 8);
      chunk.values.push_back(v);
      const Group group{valid ? "a_" + std::to_string(chunk.codes.back()) : "NULL", "b_" + std::to_string(chunk.codes2.back()),
                        v % 17 ? "text " + std::to_string(v) : "NULL"};
      ++all[group];
      ++without_k2[{group[0], "", group[2]}];
    }
  }
  const auto runtime = MakeTestRuntime(RuntimeOptions{.cpu_threads = 4, .io_threads = 1, .memory_limit = 256ULL << 20});
  Session session(runtime, 128ULL << 20);
  session.RegisterQuery("t", MakeTableQuery(session, chunks, true));
  struct Case { std::string keys; std::array<int, 3> places; const std::map<Group, int64_t>& expected; };  // Where each key is.
  for (const auto& c : {Case{"k, s", {0, -1, 1}, without_k2}, Case{"s, k", {1, -1, 0}, without_k2}, Case{"k, s, k2", {0, 2, 1}, all}}) {
    const auto result = session.Sql("SELECT " + c.keys + ", COUNT(*) AS n FROM (SELECT *, CASE WHEN v % 17 = 0 THEN NULL ELSE 'text ' || v END AS s FROM t) u "
                                    "GROUP BY " + c.keys + " ORDER BY n DESC LIMIT 10").Collect(ExecutionOptions{.profile = true});
    CHECK(HasProfilePhase(result, "GroupBy.DictCanon"));
    std::vector<int64_t> best, found;
    for (const auto& [group, count] : c.expected) best.push_back(count);
    std::ranges::sort(best, std::greater{});
    for (const auto& batch : result.batches()) {
      const auto& columns = detail::Columns(batch);
      for (uint64_t r = 0; r < batch.num_rows(); ++r) {
        Group group;
        for (size_t key = 0; key < 3; ++key) {
          if (c.places[key] < 0) continue;
          const auto text = detail::StringColumnView(columns[c.places[key]]).Get(r);
          group[key] = text ? std::string(*text) : "NULL";
        }
        std::memcpy(&found.emplace_back(), columns.back().values.data() + (columns.back().offset + r) * sizeof(int64_t), sizeof(int64_t));
        CHECK(c.expected.contains(group) && c.expected.at(group) == found.back());
      }
    }
    CHECK(found.size() == 10 && std::ranges::equal(found, std::span(best).first(10)));
  }
  runtime->Close();
}

void TestSkippedWhenMultiDictOrTooFewRowsOrMalformed() {
  MinEntriesGuard guard(128);

  // 1. Multi-dictionary table: must skip canonicalization and return exact results.
  {
    auto dict_a = std::make_shared<DictStrings>();
    auto dict_b = std::make_shared<DictStrings>();
    for (int i = 0; i < 200; ++i) {
      dict_a->Add("x_" + std::to_string(i));
      dict_b->Add("x_" + std::to_string(199 - i));
    }
    std::vector<ChunkSpec> chunks(4);
    std::map<std::optional<std::string>, std::pair<int64_t, int64_t>> expected;
    for (size_t b = 0; b < 4; ++b) {
      chunks[b].dict = (b < 2) ? dict_a : dict_b;
      for (int r = 0; r < 500; ++r) {
        const int c = r % 200;
        chunks[b].codes.push_back(c);
        chunks[b].values.push_back(1);
        const std::string s = "x_" + std::to_string((b < 2) ? c : (199 - c));
        expected[s].first += 1;
        expected[s].second += 1;
      }
    }
    const auto runtime = MakeTestRuntime(RuntimeOptions{.cpu_threads = 4, .io_threads = 1, .memory_limit = 256ULL << 20});
    Session session(runtime, 128ULL << 20);
    session.RegisterQuery("t", MakeTableQuery(session, chunks));
    const auto res = session.Sql("SELECT k, COUNT(*), SUM(v) FROM t GROUP BY k").Collect(ExecutionOptions{.profile = true});
    CHECK(!HasProfilePhase(res, "GroupBy.DictCanon"));
    CHECK(ReadKeyCountSum(res) == expected);
    runtime->Close();
  }

  // 2. Dictionary much larger than row count: must skip canonicalization.
  {
    auto dict = std::make_shared<DictStrings>();
    for (int i = 0; i < 2000; ++i) dict->Add("big_" + std::to_string(i));
    std::vector<ChunkSpec> chunks(2);
    std::map<std::optional<std::string>, std::pair<int64_t, int64_t>> expected;
    for (size_t b = 0; b < 2; ++b) {
      chunks[b].dict = dict;
      for (int r = 0; r < 250; ++r) {
        const int c = r % 20;
        chunks[b].codes.push_back(c);
        chunks[b].values.push_back(r);
        expected["big_" + std::to_string(c)].first += 1;
        expected["big_" + std::to_string(c)].second += r;
      }
    }
    const auto runtime = MakeTestRuntime(RuntimeOptions{.cpu_threads = 4, .io_threads = 1, .memory_limit = 256ULL << 20});
    Session session(runtime, 128ULL << 20);
    session.RegisterQuery("t", MakeTableQuery(session, chunks));
    const auto res = session.Sql("SELECT k, COUNT(*), SUM(v) FROM t GROUP BY k").Collect(ExecutionOptions{.profile = true});
    CHECK(!HasProfilePhase(res, "GroupBy.DictCanon"));
    CHECK(ReadKeyCountSum(res) == expected);
    runtime->Close();
  }

  // 3. Unreferenced malformed offsets: must skip canonicalization and still succeed.
  {
    auto dict = std::make_shared<DictStrings>();
    for (int i = 0; i < 200; ++i) dict->Add("ok_" + std::to_string(i));
    // Corrupt offset of unreferenced entry 199 (keep final offset valid).
    dict->offsets[199] = dict->offsets[198] - 1;
    std::vector<ChunkSpec> chunks(2);
    std::map<std::optional<std::string>, std::pair<int64_t, int64_t>> expected;
    for (size_t b = 0; b < 2; ++b) {
      chunks[b].dict = dict;
      for (int r = 0; r < 500; ++r) {
        const int c = r % 100;
        chunks[b].codes.push_back(c);
        chunks[b].values.push_back(1);
        expected["ok_" + std::to_string(c)].first += 1;
        expected["ok_" + std::to_string(c)].second += 1;
      }
    }
    const auto runtime = MakeTestRuntime(RuntimeOptions{.cpu_threads = 4, .io_threads = 1, .memory_limit = 256ULL << 20});
    Session session(runtime, 128ULL << 20);
    session.RegisterQuery("t", MakeTableQuery(session, chunks));
    const auto res = session.Sql("SELECT k, COUNT(*), SUM(v) FROM t GROUP BY k").Collect(ExecutionOptions{.profile = true});
    CHECK(!HasProfilePhase(res, "GroupBy.DictCanon"));
    CHECK(ReadKeyCountSum(res) == expected);
    runtime->Close();
  }
}

void TestSpillAndTightBudget() {
  MinEntriesGuard guard(128);
  auto dict = std::make_shared<DictStrings>();
  for (int i = 0; i < 4000; ++i) dict->Add("spill_key_" + std::to_string(i) + "_" + std::string(32, 'x'));

  std::vector<ChunkSpec> chunks(8);
  std::map<std::optional<std::string>, std::pair<int64_t, int64_t>> expected;
  for (size_t b = 0; b < chunks.size(); ++b) {
    chunks[b].dict = dict;
    for (int r = 0; r < 2000; ++r) {
      const int c = (static_cast<int>(b) * 2000 + r) % 4000;
      chunks[b].codes.push_back(c);
      chunks[b].values.push_back(c);
      const std::string s = "spill_key_" + std::to_string(c) + "_" + std::string(32, 'x');
      expected[s].first += 1;
      expected[s].second += c;
    }
  }

  const auto spill_dir = MakeTestDirectory("quixote-direct-dict-spill");
  struct Cleanup {
    std::filesystem::path dir;
    ~Cleanup() { std::error_code ec; std::filesystem::remove_all(dir, ec); }
  } cleanup{spill_dir};

  const auto runtime = MakeTestRuntime(RuntimeOptions{
      .cpu_threads = 4,
      .io_threads = 1,
      .memory_limit = 16ULL << 20,
      .spill_directory = spill_dir,
  });
  Session session(runtime, 6ULL << 20);
  session.RegisterQuery("t", MakeTableQuery(session, chunks));
  const auto res = session.Sql("SELECT k, COUNT(*), SUM(v) FROM t GROUP BY k").Collect();
  CHECK(ReadKeyCountSum(res) == expected);
  runtime->Close();
}
void TestDirectCountTopKAndDistinct() {
  MinEntriesGuard guard(128);
  auto dict = std::make_shared<DictStrings>();
  // Mix low codes (<256, L1 per-worker fast path) and high codes (>=256, range-partitioned counters),
  // plus duplicate strings and a null dictionary entry.
  dict->Add(std::string_view(""));
  dict->Add(std::nullopt);
  for (int i = 2; i < 600; ++i) dict->Add("k_" + std::to_string(i % 400));

  // 24,000 rows heavily hitting high codes (>=256) so concurrent DrainDirectPass and
  // recycled-chunk reuse run across 4 threads, while some keys stay < 15 for HAVING < 15.
  std::vector<ChunkSpec> chunks(4);
  std::map<std::optional<std::string>, int64_t> expected;
  for (size_t b = 0; b < chunks.size(); ++b) {
    chunks[b].dict = dict;
    chunks[b].code_valid.assign((6000 + 7) / 8, 0xff);
    for (int r = 0; r < 6000; ++r) {
      const int idx = static_cast<int>(b) * 6000 + r;
      const bool row_null = (idx % 97 == 0);
      int code = 0;
      if (!row_null) {
        if (idx % 10 < 7) code = 256 + (idx % 140);      // Heavy high codes (>=256, hits DrainDirectPass).
        else if (idx % 10 < 9) code = idx % 20;          // Skewed low codes (<256, hits L1 path).
        else code = 200 + ((idx / 10) % 400);            // Broad tail with rare keys (<15 hits).
      }
      chunks[b].codes.push_back(code);
      chunks[b].values.push_back(1);
      if (row_null) {
        chunks[b].code_valid[static_cast<size_t>(r / 8)] &= static_cast<uint8_t>(~(1u << (r % 8)));
        expected[std::nullopt] += 1;
      } else if (code == 1) {
        expected[std::nullopt] += 1;
      } else if (code == 0) {
        expected[std::string("")] += 1;
      } else {
        expected["k_" + std::to_string(code % 400)] += 1;
      }
    }
  }

  const auto runtime = MakeTestRuntime(RuntimeOptions{.cpu_threads = 4, .io_threads = 1, .memory_limit = 256ULL << 20});
  Session session(runtime, 128ULL << 20);
  session.RegisterQuery("t", MakeTableQuery(session, chunks));

  // 1. Single-key COUNT(*) full output.
  {
    const auto res = session.Sql("SELECT k, COUNT(*) AS n FROM t GROUP BY k").Collect();
    std::map<std::optional<std::string>, int64_t> got;
    for (const auto& batch : res.batches()) {
      const detail::StringColumnView ks(detail::Columns(batch)[0]);
      const auto& ns = detail::Columns(batch)[1];
      for (uint64_t r = 0; r < batch.num_rows(); ++r) {
        const auto sv = ks.Get(r);
        std::optional<std::string> key = sv ? std::optional<std::string>(*sv) : std::nullopt;
        int64_t cnt = 0;
        std::memcpy(&cnt, ns.values.data() + (ns.offset + r) * sizeof(int64_t), sizeof(int64_t));
        const auto [it, inserted] = got.emplace(std::move(key), cnt);
        CHECK(inserted);
      }
    }
    CHECK(got == expected);
  }

  // 2. In-place top-K without secondary tie-breaker (!keep_ties) and with tie-breaker (keep_ties), DESC & ASC.
  {
    std::vector<std::pair<int64_t, std::optional<std::string>>> rows;
    for (const auto& [k, c] : expected) rows.emplace_back(c, k);
    auto sort_desc = rows;
    std::sort(sort_desc.begin(), sort_desc.end(), [](const auto& a, const auto& b) {
      if (a.first != b.first) return a.first > b.first;
      if (a.second.has_value() != b.second.has_value()) return a.second.has_value();
      return a.second < b.second;
    });
    const auto top_ties = session.Sql("SELECT k, COUNT(*) AS n FROM t GROUP BY k ORDER BY n DESC, k ASC NULLS LAST LIMIT 12").Collect();
    CHECK(top_ties.num_rows() == 12);
    size_t idx = 0;
    for (const auto& batch : top_ties.batches()) {
      const detail::StringColumnView ks(detail::Columns(batch)[0]);
      const auto& ns = detail::Columns(batch)[1];
      for (uint64_t r = 0; r < batch.num_rows(); ++r, ++idx) {
        const auto sv = ks.Get(r);
        std::optional<std::string> key = sv ? std::optional<std::string>(*sv) : std::nullopt;
        int64_t cnt = 0;
        std::memcpy(&cnt, ns.values.data() + (ns.offset + r) * sizeof(int64_t), sizeof(int64_t));
        CHECK(cnt == sort_desc[idx].first);
        CHECK(key == sort_desc[idx].second);
      }
    }

    const auto top_noties = session.Sql("SELECT k, COUNT(*) AS n FROM t GROUP BY k ORDER BY n DESC LIMIT 7").Collect();
    CHECK(top_noties.num_rows() == 7);
    idx = 0;
    for (const auto& batch : top_noties.batches()) {
      const auto& ns = detail::Columns(batch)[1];
      for (uint64_t r = 0; r < batch.num_rows(); ++r, ++idx) {
        int64_t cnt = 0;
        std::memcpy(&cnt, ns.values.data() + (ns.offset + r) * sizeof(int64_t), sizeof(int64_t));
        CHECK(cnt == sort_desc[idx].first);
      }
    }

    auto sort_asc = rows;
    std::sort(sort_asc.begin(), sort_asc.end(), [](const auto& a, const auto& b) {
      if (a.first != b.first) return a.first < b.first;
      if (a.second.has_value() != b.second.has_value()) return a.second.has_value();
      return a.second < b.second;
    });
    const auto bot_ties = session.Sql("SELECT k, COUNT(*) AS n FROM t GROUP BY k ORDER BY n ASC, k ASC NULLS LAST LIMIT 10").Collect();
    CHECK(bot_ties.num_rows() == 10);
    idx = 0;
    for (const auto& batch : bot_ties.batches()) {
      const detail::StringColumnView ks(detail::Columns(batch)[0]);
      const auto& ns = detail::Columns(batch)[1];
      for (uint64_t r = 0; r < batch.num_rows(); ++r, ++idx) {
        const auto sv = ks.Get(r);
        std::optional<std::string> key = sv ? std::optional<std::string>(*sv) : std::nullopt;
        int64_t cnt = 0;
        std::memcpy(&cnt, ns.values.data() + (ns.offset + r) * sizeof(int64_t), sizeof(int64_t));
        CHECK(cnt == sort_asc[idx].first);
        CHECK(key == sort_asc[idx].second);
      }
    }
  }

  // 3. SELECT DISTINCT k (atomic bitset mode) + COUNT(DISTINCT k).
  {
    const auto dist = session.Sql("SELECT DISTINCT k FROM t").Collect();
    std::map<std::optional<std::string>, int64_t> seen;
    for (const auto& batch : dist.batches()) {
      const detail::StringColumnView ks(detail::Columns(batch)[0]);
      for (uint64_t r = 0; r < batch.num_rows(); ++r) {
        const auto sv = ks.Get(r);
        std::optional<std::string> key = sv ? std::optional<std::string>(*sv) : std::nullopt;
        const auto [it, inserted] = seen.emplace(std::move(key), 1);
        CHECK(inserted);
      }
    }
    CHECK(seen.size() == expected.size());
    for (const auto& [k, _] : expected) CHECK(seen.count(k) == 1);

    const auto cd = session.Sql("SELECT COUNT(DISTINCT k) FROM t").Collect();
    int64_t cnt = 0;
    const auto& col = detail::Columns(cd.batches().front())[0];
    std::memcpy(&cnt, col.values.data() + col.offset * sizeof(int64_t), sizeof(int64_t));
    CHECK(cnt == static_cast<int64_t>(expected.size() - 1));  // Excludes NULL.
  }

  // 4. HAVING < 15 + ORDER BY DESC LIMIT 5: unfiltered top groups exceed 15, so
  // premature top-K pruning before HAVING would discard all qualifying groups.
  {
    int64_t max_count = 0;
    std::vector<std::pair<int64_t, std::optional<std::string>>> rows;
    for (const auto& [k, c] : expected) {
      max_count = std::max(max_count, c);
      if (c < 15) rows.emplace_back(c, k);
    }
    CHECK(max_count > 15 && rows.size() >= 5);
    std::sort(rows.begin(), rows.end(), [](const auto& a, const auto& b) {
      if (a.first != b.first) return a.first > b.first;
      if (a.second.has_value() != b.second.has_value()) return a.second.has_value();
      return a.second < b.second;
    });
    const auto res = session.Sql(
        "SELECT k, COUNT(*) AS n FROM t GROUP BY k HAVING COUNT(*) < 15 ORDER BY n DESC, k ASC NULLS LAST LIMIT 5").Collect();
    CHECK(res.num_rows() == 5);
    size_t idx = 0;
    for (const auto& batch : res.batches()) {
      const detail::StringColumnView ks(detail::Columns(batch)[0]);
      const auto& ns = detail::Columns(batch)[1];
      for (uint64_t r = 0; r < batch.num_rows(); ++r, ++idx) {
        const auto sv = ks.Get(r);
        std::optional<std::string> key = sv ? std::optional<std::string>(*sv) : std::nullopt;
        int64_t cnt = 0;
        std::memcpy(&cnt, ns.values.data() + (ns.offset + r) * sizeof(int64_t), sizeof(int64_t));
        CHECK(cnt < 15 && cnt == rows[idx].first);
        CHECK(key == rows[idx].second);
      }
    }
  }

  // 5. Forced multi-slice finalize spill in both COUNT(*) and DISTINCT direct modes.
  {
    const auto spill_dir = MakeTestDirectory("quixote-direct-dict-spill-");
    struct DirCleanup {
      std::filesystem::path path;
      ~DirCleanup() { std::error_code ec; std::filesystem::remove_all(path, ec); }
    } cleanup{spill_dir};
    struct CapGuard {
      CapGuard() { detail::NumericPartitionHooks().replay_budget_cap.store(1, std::memory_order_relaxed); }
      ~CapGuard() { detail::NumericPartitionHooks().replay_budget_cap.store(0, std::memory_order_relaxed); }
    } cap_guard;
    // Cap each DrainSpillSlice to 32 groups so every populated partition emits multiple slices.
    SpillSliceGuard slice_guard(32);

    const auto s_runtime = MakeTestRuntime(RuntimeOptions{
        .cpu_threads = 4, .io_threads = 1, .memory_limit = 256ULL << 20, .spill_directory = spill_dir});
    Session s_session(s_runtime, 128ULL << 20);
    s_session.RegisterQuery("t", MakeTableQuery(s_session, chunks));

    const uint64_t spilled_before_cnt = s_runtime->stats().total_spilled_bytes;
    const auto spilled_cnt = s_session.Sql("SELECT k, COUNT(*) AS n FROM t GROUP BY k").Collect();
    const uint64_t spilled_after_cnt = s_runtime->stats().total_spilled_bytes;
    CHECK(spilled_after_cnt > spilled_before_cnt);
    std::map<std::optional<std::string>, int64_t> got_cnt;
    for (const auto& batch : spilled_cnt.batches()) {
      const detail::StringColumnView ks(detail::Columns(batch)[0]);
      const auto& ns = detail::Columns(batch)[1];
      for (uint64_t r = 0; r < batch.num_rows(); ++r) {
        const auto sv = ks.Get(r);
        std::optional<std::string> key = sv ? std::optional<std::string>(*sv) : std::nullopt;
        int64_t cnt = 0;
        std::memcpy(&cnt, ns.values.data() + (ns.offset + r) * sizeof(int64_t), sizeof(int64_t));
        const auto [it, inserted] = got_cnt.emplace(std::move(key), cnt);
        CHECK(inserted);
      }
    }
    CHECK(got_cnt == expected);

    const auto spilled_dist = s_session.Sql("SELECT DISTINCT k FROM t").Collect();
    const uint64_t spilled_after_dist = s_runtime->stats().total_spilled_bytes;
    CHECK(spilled_after_dist > spilled_after_cnt);
    std::map<std::optional<std::string>, int64_t> got_dist;
    for (const auto& batch : spilled_dist.batches()) {
      const detail::StringColumnView ks(detail::Columns(batch)[0]);
      for (uint64_t r = 0; r < batch.num_rows(); ++r) {
        const auto sv = ks.Get(r);
        std::optional<std::string> key = sv ? std::optional<std::string>(*sv) : std::nullopt;
        const auto [it, inserted] = got_dist.emplace(std::move(key), 1);
        CHECK(inserted);
      }
    }
    CHECK(got_dist.size() == expected.size());
    for (const auto& [k, _] : expected) CHECK(got_dist.count(k) == 1);
    s_runtime->Close();
  }

  runtime->Close();
}

void TestDirectCount64Promotion() {
  MinEntriesGuard min_guard(128);
  // Start 32-bit counters 5 away from UINT32_MAX so keys with >5 hits promote to 64-bit
  // mid-chunk while keys with 1..5 hits stay in 32-bit until promotion.
  CounterBiasGuard bias_guard(UINT32_MAX - 5);

  auto dict = std::make_shared<DictStrings>();
  dict->Add(std::string_view(""));
  dict->Add(std::nullopt);
  for (int i = 2; i < 600; ++i) dict->Add("k_" + std::to_string(i % 450));

  std::vector<ChunkSpec> chunks(4);
  std::map<std::optional<std::string>, int64_t> expected;
  for (size_t b = 0; b < chunks.size(); ++b) {
    chunks[b].dict = dict;
    chunks[b].code_valid.assign((4000 + 7) / 8, 0xff);
    for (int r = 0; r < 4000; ++r) {
      const int idx = static_cast<int>(b) * 4000 + r;
      const bool row_null = (idx % 41 == 0);
      // Heavy high codes (>=256) so partition 1 triggers 32->64-bit widening during DrainDirectPass.
      const int code = row_null ? 0 : ((idx % 3 != 0) ? (256 + (idx % 344)) : (idx % 600));
      chunks[b].codes.push_back(code);
      chunks[b].values.push_back(1);
      if (row_null) {
        chunks[b].code_valid[static_cast<size_t>(r / 8)] &= static_cast<uint8_t>(~(1u << (r % 8)));
        expected[std::nullopt] += 1;
      } else if (code == 1) {
        expected[std::nullopt] += 1;
      } else if (code == 0) {
        expected[std::string("")] += 1;
      } else {
        expected["k_" + std::to_string(code % 450)] += 1;
      }
    }
  }

  const auto read_counts = [](const Table& res) {
    std::map<std::optional<std::string>, int64_t> got;
    for (const auto& batch : res.batches()) {
      const detail::StringColumnView ks(detail::Columns(batch)[0]);
      const auto& ns = detail::Columns(batch)[1];
      for (uint64_t r = 0; r < batch.num_rows(); ++r) {
        const auto sv = ks.Get(r);
        std::optional<std::string> key = sv ? std::optional<std::string>(*sv) : std::nullopt;
        int64_t cnt = 0;
        std::memcpy(&cnt, ns.values.data() + (ns.offset + r) * sizeof(int64_t), sizeof(int64_t));
        const auto [it, inserted] = got.emplace(std::move(key), cnt);
        CHECK(inserted);
      }
    }
    return got;
  };

  const auto runtime = MakeTestRuntime(RuntimeOptions{.cpu_threads = 4, .io_threads = 1, .memory_limit = 256ULL << 20});
  Session session(runtime, 128ULL << 20);
  session.RegisterQuery("t", MakeTableQuery(session, chunks));
  CHECK(read_counts(session.Sql("SELECT k, COUNT(*) AS n FROM t GROUP BY k").Collect()) == expected);
  runtime->Close();

  // Also verify promoted 64-bit counters through forced finalize spill.
  const auto spill_dir = MakeTestDirectory("quixote-direct-dict-u64-spill-");
  struct DirCleanup {
    std::filesystem::path path;
    ~DirCleanup() { std::error_code ec; std::filesystem::remove_all(path, ec); }
  } cleanup{spill_dir};
  struct CapGuard {
    CapGuard() { detail::NumericPartitionHooks().replay_budget_cap.store(1, std::memory_order_relaxed); }
    ~CapGuard() { detail::NumericPartitionHooks().replay_budget_cap.store(0, std::memory_order_relaxed); }
  } cap_guard;
  const auto s_runtime = MakeTestRuntime(RuntimeOptions{
      .cpu_threads = 4, .io_threads = 1, .memory_limit = 256ULL << 20, .spill_directory = spill_dir});
  Session s_session(s_runtime, 128ULL << 20);
  s_session.RegisterQuery("t", MakeTableQuery(s_session, chunks));
  CHECK(read_counts(s_session.Sql("SELECT k, COUNT(*) AS n FROM t GROUP BY k").Collect()) == expected);
  s_runtime->Close();
}

void TestDirectDictRefusals() {
  MinEntriesGuard min_guard(128);
  const auto spill_dir = MakeTestDirectory("quixote-direct-dict-refusals-");
  struct DirCleanup {
    std::filesystem::path path;
    ~DirCleanup() { std::error_code ec; std::filesystem::remove_all(path, ec); }
  } cleanup{spill_dir};

  auto dict = std::make_shared<DictStrings>();
  dict->Add(std::string_view(""));
  dict->Add(std::nullopt);
  for (int i = 2; i < 600; ++i) dict->Add("k_" + std::to_string(i % 400));

  // Enough high-code rows (>8192 per partition) to trigger mid-query FlushDirectChunk -> DrainDirectPass.
  std::vector<ChunkSpec> chunks(4);
  std::map<std::optional<std::string>, int64_t> expected;
  for (size_t b = 0; b < chunks.size(); ++b) {
    chunks[b].dict = dict;
    chunks[b].code_valid.assign((6000 + 7) / 8, 0xff);
    for (int r = 0; r < 6000; ++r) {
      const int idx = static_cast<int>(b) * 6000 + r;
      const bool row_null = (idx % 37 == 0);
      const int code = row_null ? 0 : (256 + (idx % 344));
      chunks[b].codes.push_back(code);
      chunks[b].values.push_back(1);
      if (row_null) {
        chunks[b].code_valid[static_cast<size_t>(r / 8)] &= static_cast<uint8_t>(~(1u << (r % 8)));
        expected[std::nullopt] += 1;
      } else {
        expected["k_" + std::to_string(code % 400)] += 1;
      }
    }
  }

  struct Refusing final : detail::BudgetState {
    using detail::BudgetState::BudgetState;
    std::optional<uint64_t> Reserve(uint64_t bytes, bool optional) override {
      const size_t n = asked.fetch_add(1, std::memory_order_relaxed) + 1;
      if (n >= first && n - first < times) {
        if (optional) return {};
        throw EngineError(ErrorCode::ResourceLimit, "refused by the test");
      }
      return detail::BudgetState::Reserve(bytes, optional);
    }
    std::atomic<size_t> asked{0};
    size_t first = SIZE_MAX;
    size_t times = 0;
  };

  constexpr size_t kContexts = 4;
  constexpr uint64_t kLimit = 64ULL << 20;
  const auto runtime = MakeTestRuntime(RuntimeOptions{
      .cpu_threads = kContexts, .io_threads = 1, .memory_limit = 256ULL << 20, .spill_directory = spill_dir});

  const auto run_once = [&](bool distinct, uint32_t bias, size_t first, size_t times) -> std::pair<bool, size_t> {
    CounterBiasGuard bias_guard(bias);
    std::shared_ptr<Refusing> refusing;
    bool failed = false;
    std::map<std::optional<std::string>, int64_t> got;
    std::mutex got_mu;
    {
      Session session(runtime, kLimit);
      auto input = detail::QueryAccess::Data(MakeTableQuery(session, chunks)).input;
      std::vector<Expr> aggs;
      if (!distinct) aggs.push_back(CountRows());
      const auto plan = std::make_shared<detail::BoundPlan>(
          detail::BindGroupBy(detail::BindInput(input->schema), {Col("k")}, aggs));
      auto output = std::make_shared<detail::OutputState>();
      auto invoke = detail::MakePipeline(input, plan, output, /*collect=*/false, kContexts, kLimit).invoke;
      std::once_flag installed;
      auto consume = [&](const Batch& batch) {
        std::lock_guard lock(got_mu);
        const detail::StringColumnView ks(detail::Columns(batch)[0]);
        for (uint64_t r = 0; r < batch.num_rows(); ++r) {
          const auto sv = ks.Get(r);
          std::optional<std::string> key = sv ? std::optional<std::string>(*sv) : std::nullopt;
          int64_t cnt = 1;
          if (!distinct) {
            const auto& ns = detail::Columns(batch)[1];
            std::memcpy(&cnt, ns.values.data() + (ns.offset + r) * sizeof(int64_t), sizeof(int64_t));
          }
          const auto [it, inserted] = got.emplace(std::move(key), cnt);
          CHECK(inserted);
        }
      };
      const auto query = detail::RuntimeAccess::Start(
          session,
          [&](detail::QueryState& q, std::size_t idx) {
            std::call_once(installed, [&] {
              const auto& b = q.budget();
              refusing = std::make_shared<Refusing>(
                  b->state()->ledger, kLimit, b->state()->reservation.load());
              refusing->first = first;
              refusing->times = times;
              const_cast<std::shared_ptr<detail::BudgetState>&>(b->state()) = refusing;
            });
            const auto res = invoke(q, idx);
            bool wake = false;
            std::vector<Batch> ready;
            {
              std::lock_guard lock(output->mutex);
              while (auto batch = output->TakeBatch(&wake)) ready.push_back(std::move(*batch));
            }
            for (const auto& batch : ready) consume(batch);
            if (wake) q.Wake();
            return res;
          },
          {}, {}, kContexts);
      try {
        query->Wait();
        {
          std::lock_guard lock(output->mutex);
          while (auto batch = output->TakeBatch()) consume(*batch);
        }
        if (distinct) {
          CHECK(got.size() == expected.size());
          for (const auto& [k, _] : expected) CHECK(got.count(k) == 1);
        } else {
          CHECK(got == expected);
        }
      } catch (const EngineError& e) {
        if (e.code() != ErrorCode::ResourceLimit) throw;
        failed = true;
      }
    }
    const auto stats = runtime->stats();
    CHECK(!stats.working_live_bytes && !stats.active_reserved_bytes && !stats.spilled_bytes);
    CHECK(std::filesystem::is_empty(spill_dir));
    return {failed, refusing ? refusing->asked.load() : 0};
  };

  for (const auto& [distinct, bias] : std::vector<std::pair<bool, uint32_t>>{
           {false, 0}, {false, UINT32_MAX - 5}, {true, 0}}) {
    const auto [base_failed, total_asked] = run_once(distinct, bias, SIZE_MAX, 0);
    CHECK(!base_failed && total_asked > 0);
    size_t ok_after_refusal = 0, refused_runs = 0;
    const size_t step = std::max<size_t>(1, total_asked / 40);
    for (const size_t times : {size_t{1}, size_t{3}}) {
      for (size_t first = 1; first <= total_asked + 10; first += step) {
        const auto [failed, asked] = run_once(distinct, bias, first, times);
        if (failed) ++refused_runs;
        else ++ok_after_refusal;
        if (asked < first) break;
      }
    }
    CHECK(ok_after_refusal > 0 && refused_runs > 0);
  }
  runtime->Close();
}

void TestSparseCountStaysInMemoryAndTightBudget() {
  const auto spill_dir = MakeTestDirectory("quixote-direct-dict-sparse-");
  struct DirCleanup {
    std::filesystem::path path;
    ~DirCleanup() { std::error_code ec; std::filesystem::remove_all(path, ec); }
  } cleanup{spill_dir};

  // 1. Sparse low-code COUNT(*) over a 200K-entry dictionary with a small query budget must stay in
  // memory (no needless spill from over-estimating untouched partitions, or from what each of them takes).
  for (const uint64_t limit : {10ULL << 20, 12ULL << 20}) {
    auto dict = std::make_shared<DictStrings>();
    for (int i = 0; i < 200'000; ++i) dict->Add("s_" + std::to_string(i));
    std::vector<ChunkSpec> chunks(4);
    std::map<std::string, int64_t> expected;
    for (size_t b = 0; b < chunks.size(); ++b) {
      chunks[b].dict = dict;
      for (int r = 0; r < 60'000; ++r) {
        const int code = (static_cast<int>(b) * 60'000 + r) % 100;
        chunks[b].codes.push_back(code);
        chunks[b].values.push_back(1);
        expected["s_" + std::to_string(code)] += 1;
      }
    }
    const auto runtime = MakeTestRuntime(RuntimeOptions{
        .cpu_threads = 4, .io_threads = 1, .memory_limit = 64ULL << 20, .spill_directory = spill_dir});
    Session session(runtime, limit);
    session.RegisterQuery("t", MakeTableQuery(session, chunks));
    const auto res = session.Sql("SELECT k, COUNT(*) AS n FROM t GROUP BY k").Collect();
    CHECK(runtime->stats().total_spilled_bytes == 0);
    CHECK(res.num_rows() == 100);
    std::map<std::string, int64_t> got;
    for (const auto& batch : res.batches()) {
      const detail::StringColumnView ks(detail::Columns(batch)[0]);
      const auto& ns = detail::Columns(batch)[1];
      for (uint64_t r = 0; r < batch.num_rows(); ++r) {
        int64_t cnt = 0;
        std::memcpy(&cnt, ns.values.data() + (ns.offset + r) * sizeof(int64_t), sizeof(int64_t));
        const auto [it, inserted] = got.emplace(std::string(*ks.Get(r)), cnt);
        CHECK(inserted);
      }
    }
    CHECK(got == expected);
    runtime->Close();
  }

  // 2. Tight 5 MiB budget with 2 workers, 65,536 dictionary entries, and consecutive
  // 8,192-row runs hitting 255 partitions must complete cleanly without OOM.
  {
    auto dict = std::make_shared<DictStrings>();
    for (int i = 0; i < 65'536; ++i) dict->Add("b_" + std::to_string(i));
    std::vector<ChunkSpec> chunks(4);
    std::map<std::string, int64_t> expected;
    for (size_t b = 0; b < chunks.size(); ++b) {
      chunks[b].dict = dict;
      for (int p = 1; p < 256; ++p) {
        const int code = p * 256 + 1;
        for (int rep = 0; rep < 128; ++rep) {
          chunks[b].codes.push_back(code);
          chunks[b].values.push_back(1);
        }
        expected["b_" + std::to_string(code)] += 128;
      }
    }
    const auto runtime = MakeTestRuntime(RuntimeOptions{
        .cpu_threads = 2, .io_threads = 1, .memory_limit = 32ULL << 20, .spill_directory = spill_dir});
    Session session(runtime, 5ULL << 20);
    session.RegisterQuery("t", MakeTableQuery(session, chunks));
    const auto res = session.Sql("SELECT k, COUNT(*) AS n FROM t GROUP BY k").Collect();
    CHECK(res.num_rows() == 255);
    std::map<std::string, int64_t> got;
    for (const auto& batch : res.batches()) {
      const detail::StringColumnView ks(detail::Columns(batch)[0]);
      const auto& ns = detail::Columns(batch)[1];
      for (uint64_t r = 0; r < batch.num_rows(); ++r) {
        int64_t cnt = 0;
        std::memcpy(&cnt, ns.values.data() + (ns.offset + r) * sizeof(int64_t), sizeof(int64_t));
        const auto [it, inserted] = got.emplace(std::string(*ks.Get(r)), cnt);
        CHECK(inserted);
      }
    }
    CHECK(got == expected);
    runtime->Close();
  }
}
}  // namespace

int main() {
  TestSharedUniqueAndEmptyFilter();
  TestDuplicateDictAndNulls();
  TestMultiKeyAndTopK();
  TestCodedKeysBesideStoredTexts();
  TestSkippedWhenMultiDictOrTooFewRowsOrMalformed();
  TestSpillAndTightBudget();
  TestDirectCountTopKAndDistinct();
  TestDirectCount64Promotion();
  TestDirectDictRefusals();
  TestSparseCountStaysInMemoryAndTightBudget();
  std::cout << "direct_dict_codes_test: all passed\n";
  return 0;
}
