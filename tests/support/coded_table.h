// SPDX-License-Identifier: MIT
#pragma once
// A table of the application whose texts come as dictionaries, and the same rows as plain texts. The answers have to be the same.
#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <random>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "check.h"
#include "interchange/table_scan.h"
#include "query.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "sql/catalog.h"

using namespace quixote;
namespace interop = quixote::detail::interop;

template <class T>
std::shared_ptr<std::vector<T>> Keep(std::vector<T> values) { return std::make_shared<std::vector<T>>(std::move(values)); }

// The memory of a batch. Each buffer has exactly the bytes that it needs, so that the address sanitizer sees a read behind it.
struct Part {
  std::vector<std::shared_ptr<void>> buffers;
  std::vector<const void*> addresses;
  ArrowArray dictionaries[2]{}, columns[4]{};
  ArrowArray* children[4]{};
};

// Random texts in `d` and `e` as dictionaries, a number `v` that repeats, and the number `i` of the row.
struct Shape {
  size_t rows = 1000, batches = 5;
  int words = 40, longest = 12;
  bool nulls = true;           // There are rows without a text, so many of ten.
  int null_tenths = 1;
  bool entry_nulls = true;     // There are entries without one.
  size_t empty = 1;            // This batch has no entries, and no texts.
  bool twice = false;          // Each text is in the dictionary twice.
  size_t last = 0;             // So long is the text of the last entry, if not as long as the others.
  bool small_numbers = false;  // The numbers have 8 bits, and the query makes wider ones from them.
  bool registered = false;     // All numbers are checked before the queries.
  bool unaligned = false;      // Numbers and offsets begin at an odd address, as they may.
};
struct Coded {
  explicit Coded(const Shape& shape, uint32_t seed) : random(seed), registered(shape.registered) {
    schema = Schema{{Field{"d", Type::Utf8, true, {}}, Field{"e", Type::Utf8, true, {}}, Field{"v", Type::Int64, false, {}}, Field{"i", Type::Int64, false, {}}}, {}};
    int64_t row = 0;
    for (size_t b = 0; b < shape.batches; ++b) {
      const auto count = static_cast<int64_t>(b + 1 < shape.batches ? shape.rows / shape.batches : shape.rows - size_t(row));
      parts.push_back(MakePart(shape, row, count, shape.nulls && b == shape.empty));
      row += count;
    }
    rows = uint64_t(row);
    table.schema = schema;
    table.rows = rows;
    table.dictionary_columns = {2, 2, 0, 0};
    const char* format = shape.small_numbers ? "C" : "i";
    table.open = [this, format](std::span<const size_t> wanted) {
      static const auto keep = [](auto* value) { value->release = nullptr; };
      static ArrowSchema text{"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, keep, nullptr};
      struct Fields {
        ArrowSchema columns[4];
        ArrowSchema* children[4];
      };
      auto fields = std::make_shared<Fields>();
      const char* const names[]{"d", "e", "v", "i"};
      for (int c = 0; c < 4; ++c) {
        fields->columns[c] = ArrowSchema{c < 2 ? format : "l", names[c], nullptr, c < 2 ? ARROW_FLAG_NULLABLE : 0, 0, nullptr, c < 2 ? &text : nullptr, keep, nullptr};
        fields->children[c] = &fields->columns[c];
      }
      auto out = std::make_shared<interop::ForeignBatches>();
      out->free = [fields](interop::ForeignBatches& all) { all.Free(); };
      out->schema.value = ArrowSchema{"+s", "", nullptr, 0, 4, fields->children, nullptr, keep, nullptr};
      for (const auto& part : parts) {
        static const void* none[1]{nullptr};
        out->arrays.push_back(ArrowArray{part->columns[2].length, 0, 0, 1, 4, none, part->children, nullptr, keep, nullptr});
      }
      out->places = {wanted.begin(), wanted.end()};
      return out;
    };
    table.look = [open = table.open](std::span<const size_t> wanted, std::span<const uint64_t>, uint64_t) { return open(wanted); };
  }
  Coded(const Coded&) = delete;
  Coded& operator=(const Coded&) = delete;

  int Pick(int low, int high) { return std::uniform_int_distribution<int>(low, high)(random); }

  std::unique_ptr<Part> MakePart(const Shape& shape, int64_t first, int64_t count, bool empty) {
    auto part = std::make_unique<Part>();
    static const auto keep = [](ArrowArray* value) { value->release = nullptr; };
    part->addresses.reserve(20);
    const auto add = [&]<class T>(std::vector<T> values) -> const void* {
      const auto kept = Keep(std::move(values));
      part->buffers.push_back(kept);
      return kept->data();
    };
    const auto lists = [&](std::initializer_list<const void*> some) {
      const auto at = part->addresses.size();
      part->addresses.insert(part->addresses.end(), some);
      return part->addresses.data() + at;
    };
    for (int c = 0; c < 2; ++c) {
      // The dictionary leaves out its first entries, and the rows leave out the first numbers.
      const int skipped = Pick(0, 3), before = Pick(0, 9), words = empty ? 0 : shape.words;
      std::string bytes;
      std::vector<int32_t> offsets{0};
      std::vector<uint8_t> valid((skipped + words + 7) / 8);
      for (int w = 0; w < skipped + words; ++w) {
        const bool present = !shape.entry_nulls || Pick(0, 9);
        if (const int first = skipped + words / 2; shape.twice && w >= first && w - words / 2 >= skipped) {
          const int other = w - words / 2;
          bytes += bytes.substr(size_t(offsets[size_t(other)]), size_t(offsets[size_t(other) + 1] - offsets[size_t(other)]));
        } else if (shape.last && w + 1 == skipped + words) {
          bytes.append(shape.last, 'z');
        } else if (present) {
          bytes += std::string(size_t(Pick(0, shape.longest)), char('a' + w % 26)) + (Pick(0, 9) ? std::to_string(w) : "");
        }
        offsets.push_back(int32_t(bytes.size()));
        valid[size_t(w) / 8] |= uint8_t(present << (w % 8));
      }
      std::vector<int32_t> numbers;
      std::vector<uint8_t> small, row_valid(size_t(before + count + 7) / 8);
      for (int64_t r = 0; r < before + count; ++r) {
        const bool present = r >= before && !empty && (!shape.nulls || Pick(0, 9) >= shape.null_tenths);
        // There can be anything under a NULL.
        numbers.push_back(present ? Pick(0, words - 1) : 1 << 30);
        small.push_back(uint8_t(present ? numbers.back() : 255));
        row_valid[size_t(r) / 8] |= uint8_t(present << (r % 8));
      }
      const auto add_numbers = [&](std::vector<int32_t> values) -> const void* {
        if (!shape.unaligned) return add(std::move(values));
        std::vector<char> bytes_of(values.size() * sizeof(int32_t) + 1);
        std::memcpy(bytes_of.data() + 1, values.data(), bytes_of.size() - 1);
        return static_cast<const char*>(add(std::move(bytes_of))) + 1;
      };
      const auto* const number_bytes = shape.small_numbers ? add(std::move(small)) : add_numbers(std::move(numbers));
      part->dictionaries[c] = ArrowArray{words, shape.entry_nulls ? -1 : 0, skipped, 3, 0,
                                         lists({shape.entry_nulls ? add(std::move(valid)) : nullptr, add_numbers(std::move(offsets)), add(std::vector<char>(bytes.begin(), bytes.end()))}),
                                         nullptr, nullptr, keep, nullptr};
      part->columns[c] = ArrowArray{count, shape.nulls ? -1 : 0, before, 2, 0, lists({shape.nulls ? add(std::move(row_valid)) : nullptr, number_bytes}),
                                    nullptr, &part->dictionaries[c], keep, nullptr};
    }
    std::vector<int64_t> v, i;
    for (int64_t r = 0; r < count; ++r) {
      v.push_back(Pick(0, 200));
      i.push_back(first + r);
    }
    part->columns[2] = ArrowArray{count, 0, 0, 2, 0, lists({nullptr, add(std::move(v))}), nullptr, nullptr, keep, nullptr};
    part->columns[3] = ArrowArray{count, 0, 0, 2, 0, lists({nullptr, add(std::move(i))}), nullptr, nullptr, keep, nullptr};
    for (int c = 0; c < 4; ++c) part->children[c] = &part->columns[c];
    return part;
  }

  // The table as `name` of this session.
  void AddTo(Session& session, const std::string& name) const {
    const std::shared_ptr<const interop::TableInMemory> as_it_is(std::shared_ptr<void>(), &table);
    if (!registered) return session.RegisterQuery(name, interop::ScanTable(session, as_it_is));
    const auto scan = interop::CaptureRegisteredScan(table.open(std::array<size_t, 4>{0, 1, 2, 3}), schema);
    session.RegisterQuery(name, detail::QueryAccess::Make(session, std::make_shared<detail::Input>(scan->plan)));
  }

  std::mt19937 random;
  const bool registered;
  Schema schema;
  uint64_t rows = 0;
  std::vector<std::unique_ptr<Part>> parts;
  interop::TableInMemory table;
};

// Two sessions with the table `t` and a part of it as `u`: one reads it with its dictionaries, the other with plain texts.
struct Both {
  Both(const Coded& coded, const std::shared_ptr<Runtime>& runtime, uint64_t limit = uint64_t{1} << 28)
      : numbers(runtime, limit), texts(runtime, limit) {
    Session maker(MakeTestRuntime({2, 1, uint64_t{1} << 30}));
    coded.AddTo(maker, "t");
    const auto plain = maker.Sql("SELECT * FROM t").Collect();
    CHECK(plain.num_rows() == coded.rows);
    const auto some = maker.Sql("SELECT d AS name, i, v FROM t WHERE i % 3 <> 1 AND i < 700").Collect();
    coded.AddTo(numbers, "t");
    texts.RegisterTable("t", plain);
    for (auto* session : {&numbers, &texts}) session->RegisterTable("u", some);
  }
  static std::vector<std::string> Lines(const Session& session, const std::string& sql) {
    const auto result = session.Sql(sql).Collect();
    std::vector<std::string> lines;
    for (const auto& batch : result.batches())
      for (uint64_t row = 0; row < batch.num_rows(); ++row) lines.push_back(detail::ShowRow(batch, row));
    if (sql.find("ORDER BY") == sql.npos) std::ranges::sort(lines);
    return lines;
  }
  // With `reads`, a step reads some of the texts itself.
  void Check(const std::string& sql, bool reads = false) const {
    auto& written = interop::DictFilterHooks().decoded_texts;
    written.store(0);
    const auto lines = Lines(numbers, sql);
    // Otherwise the scan has written out the texts of all rows, and this test says nothing.
    if (written.load() && !reads) throw std::runtime_error("the scan writes texts out: " + sql);
    if (lines != Lines(texts, sql)) throw std::runtime_error("another answer than with plain texts: " + sql);
  }
  static detail::RowSums Sums(const Session& session, const std::string& sql) {
    const auto result = session.Sql(sql).Collect();
    detail::RowSums sums;
    for (const auto& batch : result.batches()) sums.Add(batch);
    return sums;
  }
  Session numbers, texts;
};
