// SPDX-License-Identifier: MIT
#pragma once
#include <array>
#include <atomic>
#include <functional>
#include <optional>
#include "../batch.h"
#include "../raw_array.h"
#include "../swiss_table.h"

namespace quixote::detail {
// The columns that name the series of a row, and the one that holds its time.
struct SeriesColumns {
  std::vector<size_t> keys;
  size_t time;
};
// Throws unless a SeriesIndex can work with columns of these types.
void CheckSeriesTypes(const Schema& schema, const SeriesColumns& columns);

// Whether two rows have the same keys. They must not be null.
bool EqualKeys(const Schema& schema, std::span<const size_t> keys, std::span<const Column> columns, uint64_t row,
               std::span<const size_t> other_keys, std::span<const Column> others, uint64_t other);
// Sets changed[i] if row `begin + i` has other keys than the row before it. changed[0] is always set.
void MarkSeriesChanges(const Schema& schema, std::span<const size_t> keys, std::span<const Column> columns,
                       uint64_t begin, std::span<uint8_t> changed);
// The time of each row from `begin` on, as signed numbers with the same order and distances. Ignores nulls.
void ReadTimes(Type type, const Column& column, uint64_t begin, std::span<int64_t> times);

// Holds a table in memory and finds its rows by series and time.
//
// A position counts the rows by series and then by time. Rows with equal times keep their source
// order. Rows with a null key or time have no position.
//
// Time series mostly arrive with each series in one piece and in the order of time. Such a table is
// indexed as it is, whatever the order of its series. The rows of any other table are first distributed
// to their series, in one pass, and then only the series whose times go backward are sorted.
class SeriesIndex {
 public:
  static constexpr uint32_t none = UINT32_MAX;
  struct Range { uint32_t begin, end; };
  struct Row { uint32_t batch, row; };
  // What a thread needs to look up series.
  struct Lookup {
    static constexpr size_t rows = SwissTable::kMiniBatchLength;
    explicit Lookup(std::pmr::memory_resource* resource)
        : workspace(resource, 64 * 1024), words(resource), texts(resource) {}
    swiss_util::TempVectorStack workspace;
    // The keys of the rows, `rows` places for each key column. A string has its hash here and its bytes in `texts`.
    std::pmr::vector<uint64_t> words;
    std::pmr::vector<std::string_view> texts;
    std::array<uint32_t, rows> hashes, ids;
    std::array<uint8_t, rows> slots, valid;
    std::array<uint8_t, rows / 8> matches;
    std::array<uint16_t, rows> absent;
  };

  SeriesIndex(std::shared_ptr<BudgetResource> resource, const Schema& schema, SeriesColumns columns,
              size_t task_rows = 65536, size_t lookup_rows = Lookup::rows);

  // Takes the next rows of the table. Not thread-safe.
  void Append(const std::shared_ptr<QueryBudget>& budget, Batch batch);
  // Builds the index after the last Append, in phases. Returns the number of tasks in the next phase, or
  // zero when the index is ready. Call it again once all tasks of the phase have run. If `stopped` returns
  // true, the index is not needed any more and may stay incomplete.
  size_t NextPhase(const std::function<bool()>& stopped);
  // Tasks of a phase can run in any order and at the same time.
  void RunTask(size_t task, const std::function<bool()>& stopped);
  // Whether the rows are not in the order of positions.
  bool distributed() const { return !rows_.empty(); }

  size_t series() const { return ranges_.size(); }
  // The rows in source order, and the number of rows before each batch.
  std::span<const Batch> batches() const { return batches_; }
  std::span<const uint32_t> starts() const { return starts_; }
  // The number of positions.
  uint32_t size() const { return distributed() ? static_cast<uint32_t>(rows_.size()) : size_; }
  Range range(uint32_t series) const { return ranges_[series]; }
  std::span<const int64_t> times() const { return {times_.data(), times_.size()}; }
  // The series with the keys of some rows of another table, or `none`. `keys` are its key columns.
  void Find(std::span<const size_t> keys, std::span<const Column> columns, std::span<const uint64_t> rows,
            std::span<uint32_t> series, Lookup& lookup) const;

  // The rows at `positions`. A position `none` gives a row with batch `none`.
  void Locate(std::span<const uint32_t> positions, std::span<Row> rows) const;
  // One column of these rows, with a null for each row that is not there.
  Column Gather(const std::shared_ptr<QueryBudget>& budget, size_t column, std::span<const Row> rows) const;

 private:
  enum class Phase : uint8_t { Append, Check, Group, Distribute, Order, Ready };
  // Numbers different keys from zero, in the order in which they come.
  struct Dictionary {
    explicit Dictionary(std::pmr::memory_resource* resource)
        : table(resource), rows(resource), words(resource), texts(resource) {}
    size_t size() const { return rows.size(); }
    SwissTable table;
    std::pmr::vector<Row> rows;  // The first row with each of them.
    // As in Lookup, but with the words of each key side by side. The bytes of strings stay in the batches.
    std::pmr::vector<uint64_t> words;
    std::pmr::vector<std::string_view> texts;
  };
  // Some rows in source order. They all lie in one batch.
  struct Chunk {
    Chunk(uint32_t batch, uint32_t row, uint32_t begin, uint32_t count, std::pmr::memory_resource* resource)
        : batch(batch), row(row), begin(begin), count(count), stretches(resource), keys(resource), places(resource) {}
    uint32_t batch, row, begin, count;
    std::pmr::vector<uint32_t> stretches;  // Where the keys differ from those of the row before.
    std::pmr::vector<Row> keys;            // The first row with each different key.
    // For each of these keys the number of its rows, and then the position of the next one.
    std::pmr::vector<uint32_t> places;
  };
  struct View {
    explicit View(const Column& column);
    const std::byte* values;
    const uint8_t* valid;
    const std::byte* offsets;  // Of strings.
    uint64_t offset;
    uint8_t offset_width;
  };
  // What Compare gets from Match.
  struct Matching {
    const Dictionary& dictionary;
    const Lookup& lookup;
    std::span<const uint8_t> texts;
  };

  // Loads `count` rows of key column `key` into a lookup. `at(i)` gives the view and the row of the i-th.
  template <class Source>
  void Load(size_t key, size_t count, Lookup& lookup, Source at) const;
  void StartLoad(size_t count, Lookup& lookup) const;
  // Finds the numbers of the loaded keys.
  void Match(const Dictionary& dictionary, size_t count, Lookup& lookup) const;
  static void Compare(int count, const uint16_t* selection, const uint32_t* ids, uint32_t* mismatches, uint16_t* out,
                      void* context);
  // The numbers of the keys of rows without null keys. New keys get the next numbers.
  void Number(Dictionary& dictionary, std::span<const Row> rows, uint32_t* numbers, Lookup& lookup) const;
  Row At(uint32_t position) const;
  bool SameKeys(Row a, Row b) const;
  void Check(Chunk& chunk);
  void Group(Chunk& chunk);
  void Distribute(Chunk& chunk);
  void Order(uint32_t series, std::pmr::vector<std::pair<int64_t, Row>>& scratch);
  // Makes each stretch of equal keys a series. False if a series has two of them.
  bool NumberStretches(const std::function<bool()>& stopped);
  void PlaceGroups(const std::function<bool()>& stopped);
  template <class Get>
  Column GatherFixed(const std::shared_ptr<QueryBudget>& budget, size_t column, std::span<const Row> rows, Get get) const;

  std::shared_ptr<BudgetResource> resource_;
  const Schema& schema_;
  const SeriesColumns columns_;
  const size_t task_rows_, lookup_rows_;  // Rows of one task, and keys that are looked up together.
  std::pmr::vector<uint8_t> text_keys_;  // Whether each key is a string.
  Phase phase_ = Phase::Append;
  std::pmr::vector<Batch> batches_;
  std::pmr::vector<uint32_t> starts_;  // The number of rows before each batch.
  std::pmr::vector<View> views_;       // Each column of each batch.
  uint32_t size_ = 0;
  std::pmr::vector<Chunk> chunks_;
  std::pmr::vector<uint32_t> tasks_;  // The first series of each task that orders some.
  std::atomic<bool> in_order_{true};
  // All tasks together fill these three before anybody reads them. One thread would need longer to clear them.
  RawArray<uint32_t> groups_;  // For each source row, the number of its key in its chunk.
  RawArray<int64_t> times_;
  RawArray<Row> rows_;  // By position, if that is not the source order.
  std::pmr::vector<Range> ranges_;
  std::optional<Dictionary> dictionary_;
};

// The first position in [begin, end) whose time is later than `time`, or not earlier than it if `inclusive`.
// Looks near `hint` first, so a run of increasing times costs little for each.
template <bool inclusive>
uint32_t SearchTime(const int64_t* times, uint32_t begin, uint32_t end, int64_t time, uint32_t hint) {
  const auto before = [&](uint32_t i) { return inclusive ? times[i] < time : times[i] <= time; };
  uint32_t low = begin, high = end;
  hint = std::clamp(hint, begin, end);
  if (hint < end && before(hint)) {
    low = hint + 1;
    for (uint32_t step = 1; step < end - hint; step *= 2) {
      if (!before(hint + step)) {
        high = hint + step;
        break;
      }
      low = hint + step + 1;
      if (step > UINT32_MAX / 2) break;
    }
  } else {
    high = hint;
    for (uint32_t step = 1; step <= hint - begin; step *= 2) {
      if (before(hint - step)) {
        low = hint - step + 1;
        break;
      }
      high = hint - step;
      if (step > UINT32_MAX / 2) break;
    }
  }
  while (low < high) {
    const auto middle = low + (high - low) / 2;
    if (before(middle)) low = middle + 1;
    else high = middle;
  }
  return low;
}
}  // namespace quixote::detail
