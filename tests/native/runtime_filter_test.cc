// SPDX-License-Identifier: MIT
#include "runtime_filter.h"
#include "batch.h"
#include "check.h"
#include "decimal.h"
#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <limits>
#include <thread>
#include <vector>
#if defined(__unix__) || defined(__APPLE__)
#include <sys/mman.h>
#include <unistd.h>
#endif

using namespace quixote::detail;

namespace {
#if defined(__unix__) || defined(__APPLE__)
// Places the end of every allocation at a page that nobody may read.
class GuardedResource : public std::pmr::memory_resource {
  size_t page_ = static_cast<size_t>(sysconf(_SC_PAGESIZE));
  size_t Pages(size_t bytes) const { return (bytes + page_ - 1) / page_ * page_; }
  void* do_allocate(size_t bytes, size_t) override {
    auto* base = static_cast<std::byte*>(
        mmap(nullptr, Pages(bytes) + page_, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0));
    CHECK(base != MAP_FAILED);
    CHECK(mprotect(base + Pages(bytes), page_, PROT_NONE) == 0);
    return base + Pages(bytes) - bytes;
  }
  void do_deallocate(void* p, size_t bytes, size_t) override {
    munmap(static_cast<std::byte*>(p) + bytes - Pages(bytes), Pages(bytes) + page_);
  }
  bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
};
#else
using GuardedResource = std::pmr::unsynchronized_pool_resource;
#endif

// An exact map needs one bit for each value of the key range, and no more.
void TestExactMapTakesTheWordsOfItsRange() {
  constexpr size_t words = 5000;
  constexpr int64_t low = -1000, high = low + int64_t(words) * 64 - 1;
  GuardedResource guarded;
  RuntimeFilter refused(low, high, 100, (words - 1) * 8, &guarded, true);
  CHECK(!refused.dense());
  RuntimeFilter filter(low, high, 100, words * 8, &guarded, true), parallel(low, high, 100, words * 8, &guarded, true, true);
  CHECK(filter.dense() && filter.words().size() == words);
  std::vector<int64_t> keys{low, low + 1, low + 63, low + 64, 0, 262143, 262144, high - 64, high - 63, high};
  for (auto key : keys) filter.Insert(key);
  CHECK(filter.distinct_keys() == keys.size());
  parallel.ClearRange(0, words);
  parallel.AddDistinct(parallel.InsertRangeAtomic(keys));
  CHECK(parallel.same_members(filter) && parallel.distinct_keys() == keys.size());
  // Neighbours of the keys, and keys that lie outside by the size of the map or by a power of two.
  std::vector<int64_t> probes = keys;
  for (auto key : keys)
    for (int64_t delta : {int64_t{1}, int64_t{64}, int64_t{words} * 64, int64_t{8192} * 64, int64_t{1} << 30}) {
      probes.push_back(key - delta);
      probes.push_back(key + delta);
    }
  std::vector<int64_t> wide = probes;
  wide.insert(wide.end(), {INT64_MIN, INT64_MAX, int64_t{1} << 40, -(int64_t{1} << 40)});
  auto check = [&](const auto& values) {
    using Value = typename std::remove_cvref_t<decltype(values)>::value_type;
    for (size_t start = 0; start < values.size(); ++start) {
      const auto count = static_cast<unsigned>(std::min<size_t>(64, values.size() - start));
      uint64_t expected = 0;
      for (unsigned i = 0; i < count; ++i)
        if (std::ranges::find(keys, int64_t{values[start + i]}) != keys.end()) expected |= uint64_t{1} << i;
      CHECK(filter.Mask(reinterpret_cast<const std::byte*>(values.data() + start), sizeof(Value), count) == expected);
    }
  };
  check(wide);
  check(std::vector<int32_t>(probes.begin(), probes.end()));
  // Inserting a key outside of the range changes nothing.
  filter.Insert(high + 1);
  filter.Insert(low - 1);
  CHECK(filter.same_members(parallel) && filter.distinct_keys() == keys.size());
}

// A DECIMAL has 16 bytes, and a scan can hand it over with 4 or 8. The filter sees the same numbers each time.
void TestDecimalsOfEachWidth() {
  RuntimeFilter filter(-900, 900, 37, 256, std::pmr::new_delete_resource());
  for (int64_t key = -900; key <= 900; key += 50) filter.Insert(key);
  const auto of_type = KeyLanes::Of(quixote::Type::Decimal128(9, 2));
  CHECK(of_type && !KeyLanes::Of(quixote::Type::Decimal128(19, 2)));
  for (const uint8_t width : {0, 4, 8}) {
    Column column;
    column.value_width = width;
    const auto lanes = of_type->In(column);
    for (const unsigned count : {1u, 7u, 64u}) {
      std::vector<std::byte> bytes(count * lanes.step());
      uint64_t expected = 0;
      for (unsigned i = 0; i < count; ++i) {
        const Int128 key = -925 + 25 * int(i);
        std::memcpy(bytes.data() + i * lanes.step(), &key, lanes.step());
        expected |= uint64_t(filter.Contains(static_cast<int64_t>(key))) << i;
        CHECK(lanes.Load(bytes.data() + i * lanes.step()) == key);
      }
      CHECK(filter.Mask(bytes.data(), lanes, count) == expected);
    }
  }
}

// Neighbors that belong to one word of the map are set together. With these steps they share a word, or are just in the next one.
void TestKeysInSteps() {
  auto* resource = std::pmr::new_delete_resource();
  for (const int64_t step : {1, 31, 32, 63, 64, 65, 128}) {
    for (const int64_t low : {int64_t{-640}, int64_t{7}}) {
      std::vector<int64_t> keys;
      for (int64_t i = 0; i < 300; ++i) keys.push_back(low + i * step);
      RuntimeFilter one_by_one(low, keys.back(), keys.size(), 1 << 16, resource, true), together(low, keys.back(), keys.size(), 1 << 16, resource, true);
      for (const auto key : keys) one_by_one.Insert(key);
      CHECK(one_by_one.dense() && one_by_one.distinct_keys() == keys.size());
      CHECK(together.InsertRangeAtomic(keys) == keys.size());
      CHECK(together.InsertRangeAtomic(keys) == 0);
      together.AddDistinct(keys.size());
      CHECK(together.same_members(one_by_one));
    }
  }
}
}  // namespace

int main() {
  TestExactMapTakesTheWordsOfItsRange();
  TestKeysInSteps();
  TestDecimalsOfEachWidth();
  auto* resource = std::pmr::new_delete_resource();
  for (bool wide : {false, true}) {
    const int64_t lo = wide ? INT64_MIN : -511, hi = wide ? INT64_MAX : 777;
    RuntimeFilter filter(lo, hi, 53, 256, resource);
    CHECK(filter.dense() != wide);
    filter.Insert(lo);
    filter.Insert(hi);
    for (int i = -255; i <= 255; i += 10) filter.Insert(i);
    CHECK(filter.words().size_bytes() <= 256);
    if (wide) {
      size_t false_positives = 0;
      for (int i = 1000; i < 11000; ++i) false_positives += filter.Contains(i);
      CHECK(false_positives < 2000);
    }
    for (unsigned width : {4u, 8u}) {
      std::array<std::byte, 513> bytes;
      for (unsigned trial = 0; trial < 20; ++trial) {
        uint64_t expected = 0;
        for (unsigned i = 0; i < 64; ++i) {
          int64_t key = -300 + 31 * int64_t(trial) + i;
          if (width == 8 && i == 0) key = lo;
          if (width == 8 && i == 1) key = hi;
          auto narrow = static_cast<int32_t>(key);
          if (width == 4) std::memcpy(bytes.data() + 1 + i * width, &narrow, width);
          else std::memcpy(bytes.data() + 1 + i * width, &key, width);
          bool member = key == lo || key == hi || (key >= -255 && key <= 255 && (key + 255) % 10 == 0);
          CHECK(!member || filter.Contains(key));
          if (!wide) CHECK(filter.Contains(key) == member);
          if (filter.Contains(key)) expected |= uint64_t{1} << i;
        }
        for (unsigned n = 1; n <= 64; ++n) {
          const auto tail = UINT64_MAX >> (64 - n);
          CHECK(filter.Mask(bytes.data() + 1, width, n) == (expected & tail));
        }
      }
    }
  }
  // Keys differing by the padded bitmap domain or by 2^32 must not alias.
  for (int64_t low : {INT64_MIN, int64_t{-73}, INT64_MAX - 511}) {
    RuntimeFilter filter(low, low + 511, 13, 64, resource);
    filter.Insert(low);
    filter.Insert(low + 255);
    filter.Insert(low + 511);
    const std::array<uint64_t, 8> delta{0, 511, 255, 256, 512, 0x100000000, UINT64_MAX, 510};
    std::array<int64_t, 64> keys;
    for (size_t i = 0; i < keys.size(); ++i)
      keys[i] = std::bit_cast<int64_t>(uint64_t(low) + delta[i % 8]);
    for (unsigned n = 1; n <= 64; ++n)
      CHECK(filter.Mask(std::as_bytes(std::span(keys)).data(), 8, n) ==
            (UINT64_C(0x0707070707070707) & (UINT64_MAX >> (64 - n))));
  }
  // Sparse bounded domains can represent four disjoint ranges with one
  // bitmap. A collision may pass, but unrelated low bits must stay clear.
  for (int64_t low : {INT64_MIN, int64_t{-311}, INT64_MAX - 400000}) {
    constexpr int64_t period = 1 << 17;
    RuntimeFilter filter(low, low + 3 * period + 7, 4096, period / 8, resource);
    for (int64_t offset = 7; offset < period; offset += 128)
      filter.Insert(low + offset);
    std::array<int64_t, 64> block;
    for (int64_t start = 0; start < 3 * period; start += 64) {
      for (int i = 0; i < 64; ++i) block[i] = low + start + i;
      CHECK(filter.Mask(std::as_bytes(std::span(block)).data(), 8, 64) ==
            (start % 128 == 0 ? 128u : 0u));
    }
    const std::array<uint64_t, 8> deltas{7, period + 7, 2 * period + 7, 3 * period + 7,
                                         3 * period + 8, 8, UINT64_MAX, 4 * period + 7};
    std::array<int64_t, 64> keys;
    for (size_t i = 0; i < keys.size(); ++i)
      keys[i] = std::bit_cast<int64_t>(uint64_t(low) + deltas[i % deltas.size()]);
    auto check_tails = [&](const auto& values) {
      const auto* bytes = std::as_bytes(std::span(values)).data();
      for (unsigned n = 1; n <= 64; ++n) {
        const auto expected = UINT64_C(0x0f0f0f0f0f0f0f0f) & (UINT64_MAX >> (64 - n));
        CHECK(RuntimeMaskScalar(filter, bytes, sizeof(values[0]), n) == expected);
        CHECK(filter.Mask(bytes, sizeof(values[0]), n) == expected);
      }
    };
    check_tails(keys);
    if (low == -311) {
      std::array<int32_t, 64> narrow;
      for (size_t i = 0; i < keys.size(); ++i) narrow[i] = static_cast<int32_t>(keys[i]);
      check_tails(narrow);
    }
  }
  // Probe samples size a streaming build's bitmap. Members outside the
  // sample still match, including both ends of the signed domain.
  {
    constexpr int64_t period = 1 << 17;
    const std::array<int64_t, 2> sample{7, 3 * period + 7};
    RuntimeFilter filter(sample, 4096, period / 8, resource);
    for (int64_t key : {int64_t{7}, INT64_MIN + 17, INT64_MAX - 11, int64_t{-4099}, INT64_C(1000000000001)})
      filter.Insert(key);
    const std::array<int64_t, 8> probe{7, period + 7, 2 * period + 7, 3 * period + 7,
                                       INT64_MIN + 17, INT64_MAX - 11, -4099, INT64_C(1000000000001)};
    const std::array<int32_t, 8> narrow_probe{7, period + 7, 2 * period + 7, 3 * period + 7,
                                             -4099, 0, 8, 42};
    auto check = [&]<class T>(const std::array<T, 8>& values, uint8_t matches) {
      std::array<T, 64> keys;
      for (size_t i = 0; i < keys.size(); ++i) keys[i] = values[i % values.size()];
      const auto* bytes = std::as_bytes(std::span(keys)).data();
      for (unsigned n = 1; n <= 64; ++n) {
        const auto expected = (UINT64_C(0x0101010101010101) * matches) & (UINT64_MAX >> (64 - n));
        CHECK(RuntimeMaskScalar(filter, bytes, sizeof(keys[0]), n) == expected);
        CHECK(filter.Mask(bytes, sizeof(keys[0]), n) == expected);
      }
    };
    check(probe, 0xf1);
    check(narrow_probe, 0x11);
  }
  RuntimeFilter empty(INT64_MAX, INT64_MIN, 0, 0, resource);
  CHECK(empty.empty() && !empty.Contains(0));

  // Deferred zeroing and atomic multi-threaded insertion match serial builds.
  {
    constexpr int64_t lo = -100000, hi = 200000;
    std::vector<int64_t> keys;
    keys.reserve(120000);
    for (int64_t k = lo; k <= hi; k += 5) {
      keys.push_back(k);
      if ((k & 15) == 0) keys.push_back(k);  // intentional duplicates across slices
    }
    RuntimeFilter serial(lo, hi, keys.size(), 1 << 20, resource, true, false);
    for (int64_t k : keys) serial.Insert(k);

    RuntimeFilter parallel(lo, hi, keys.size(), 1 << 20, resource, true, true);
    CHECK(parallel.dense());
    const size_t words = parallel.words().size();
    CHECK(words > 0);
    constexpr size_t kThreads = 4;
    {
      std::vector<std::thread> workers;
      for (size_t t = 0; t < kThreads; ++t) {
        const size_t begin = words * t / kThreads;
        const size_t end = words * (t + 1) / kThreads;
        workers.emplace_back([&, begin, end] { parallel.ClearRange(begin, end); });
      }
      for (auto& w : workers) w.join();
    }
    std::array<uint64_t, kThreads> counts{};
    {
      std::vector<std::thread> workers;
      for (size_t t = 0; t < kThreads; ++t) {
        const size_t begin = keys.size() * t / kThreads;
        const size_t end = keys.size() * (t + 1) / kThreads;
        workers.emplace_back([&, t, begin, end] {
          counts[t] = parallel.InsertRangeAtomic(std::span(keys).subspan(begin, end - begin));
        });
      }
      for (auto& w : workers) w.join();
    }
    uint64_t total_distinct = 0;
    for (auto c : counts) total_distinct += c;
    parallel.AddDistinct(total_distinct);
    CHECK(parallel.same_members(serial));
    CHECK(parallel.distinct_keys() == serial.distinct_keys());
    for (int64_t k = lo - 5; k <= lo + 200; ++k) CHECK(parallel.Contains(k) == serial.Contains(k));
    for (int64_t k = hi - 200; k <= hi + 5; ++k) CHECK(parallel.Contains(k) == serial.Contains(k));
  }
}
