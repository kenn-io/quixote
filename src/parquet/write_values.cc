// SPDX-License-Identifier: MIT
#include "write_values.h"
#include "write_delta.h"
#include "write_runs.h"
#include "batch.h"
#include "temporal.h"
#include "vendor/arrow/bit_util.h"
#include <array>
#include <bit>

namespace quixote::detail::parquet_write {
namespace {
// Calls `visit` with the first index and the bits of up to 64 values at a time.
template <class Visit>
void ForValid(const uint8_t* valid, size_t index, size_t count, const Visit& visit) {
  for (size_t i = 0, length; i < count; i += length) {
    const auto bit = (index + i) % 8;
    length = std::min(64 - bit, count - i);
    uint64_t mask = 0;
    std::memcpy(&mask, valid + (index + i) / 8, (bit + length + 7) / 8);
    if constexpr (std::endian::native == std::endian::big) mask = __builtin_bswap64(mask);
    mask = mask >> bit & (length < 64 ? (uint64_t{1} << length) - 1 : UINT64_MAX);
    visit(i, length, mask);
  }
}

// Calls `visit` with a value of the type that the words have, which are native words here.
template <class Visit>
auto WithWord(Type type, const Visit& visit) {
  if (type == Type::UInt32) return visit(uint32_t{});
  if (type == Type::UInt64) return visit(uint64_t{});
  return WordSize(type) == 4 ? visit(int32_t{}) : visit(int64_t{});
}
}  // namespace

size_t WordSize(Type type) {
  if (type.has_byte_offsets()) return 0;
  return type == Type::Date64() ? 4 : std::max<size_t>(ValueBitWidth(type) / 8, 4);
}

void AppendWords(Type type, const std::byte* values, const uint8_t* valid, size_t index, size_t count, Bytes& words) {
  const auto lane = WordSize(type), before = words.size();
  size_t present = valid ? 0 : count;
  if (valid) ForValid(valid, index, count, [&](size_t, size_t, uint64_t mask) { present += std::popcount(mask); });
  if (present > (INT32_MAX - std::min<size_t>(before, INT32_MAX)) / lane)
    throw EngineError(ErrorCode::ResourceLimit, "Parquet page exceeds format limit");
  words.resize(before + present * lane);
  auto* to = words.data() + before;
  const auto append = [&]<class T>(T, const auto& convert) {
    values += index * sizeof(T);
    const auto one = [&](size_t i) {
      T value;
      std::memcpy(&value, values + i * sizeof(T), sizeof(T));
      auto word = convert(value);
      std::memcpy(to, &word, sizeof(word));
      if constexpr (std::endian::native == std::endian::big) std::reverse(to, to + sizeof(word));
      to += sizeof(word);
    };
    if (present == count) {
      for (size_t i = 0; i < count; ++i) one(i);
    } else ForValid(valid, index, count, [&](size_t begin, size_t length, uint64_t mask) {
      if (mask == UINT64_MAX) for (size_t i = 0; i < length; ++i) one(begin + i);
      else for (; mask; mask &= mask - 1) one(begin + std::countr_zero(mask));
    });
  };
  const auto widen = [](auto value) { return int32_t{value}; };
  const auto keep = [](auto value) { return value; };
  if (type.is_time()) {
    const auto day = TicksPerDay(type);
    const auto checked = [&](auto value) {
      if (value < 0 || value >= day)
        throw EngineError(ErrorCode::Invalid, "Parquet TIME requires values from 00:00:00 to before 24:00:00");
      return value;
    };
    if (type.unit() == TimeUnit::Second) return append(int32_t{}, [&](int32_t value) { return checked(value) * 1000; });
    return lane == 4 ? append(int32_t{}, checked) : append(int64_t{}, checked);
  }
  switch (type.id()) {
    case TypeId::kDate64:
      return append(int64_t{}, [](int64_t value) {
        if (value % 86400000) throw EngineError(ErrorCode::Invalid, "Parquet DATE requires midnight Date64 values");
        const auto day = value / 86400000;
        if (day < INT32_MIN || day > INT32_MAX) throw EngineError(ErrorCode::Invalid, "Parquet DATE overflow");
        return static_cast<int32_t>(day);
      });
    case TypeId::Timestamp:
      if (type.unit() != TimeUnit::Second) break;
      return append(int64_t{}, [&](int64_t value) {
        constexpr auto most = std::numeric_limits<int64_t>::max() / 1000;
        if (value > most || value < -most)
          throw EngineError(ErrorCode::Invalid, "Parquet has no seconds, and this " + type.ToString() + " value is too large in milliseconds");
        return value * 1000;
      });
    case TypeId::Int8: return append(int8_t{}, widen);
    case TypeId::UInt8: return append(uint8_t{}, widen);
    case TypeId::Int16: return append(int16_t{}, widen);
    case TypeId::UInt16: return append(uint16_t{}, widen);
    default: break;
  }
  if (present == count && std::endian::native == std::endian::little) {
    if (count) std::memcpy(to, values + index * lane, count * lane);
  } else if (lane == 4) append(uint32_t{}, keep);
  else append(uint64_t{}, keep);
}

std::pair<Int128, Int128> WordBounds(Type type, std::span<const std::byte> words) {
  return WithWord(type, [&]<class Word>(Word) -> std::pair<Int128, Int128> {
    // Eight at a time, so that the compiler can use vectors.
    std::array<Word, 8> low, high, next;
    low.fill(std::numeric_limits<Word>::max());
    high.fill(std::numeric_limits<Word>::lowest());
    const auto count = words.size() / sizeof(Word);
    const auto look = [&](size_t i, size_t some) {
      std::memcpy(next.data(), words.data() + i * sizeof(Word), some * sizeof(Word));
      if constexpr (std::endian::native == std::endian::big)
        for (auto& word : next) std::reverse(reinterpret_cast<std::byte*>(&word), reinterpret_cast<std::byte*>(&word + 1));
      for (size_t j = 0; j < 8; ++j) low[j] = next[j] < low[j] ? next[j] : low[j];
      for (size_t j = 0; j < 8; ++j) high[j] = next[j] > high[j] ? next[j] : high[j];
    };
    for (size_t i = 0; i + 8 <= count; i += 8) look(i, 8);
    if (count >= 8 && count % 8) look(count - 8, 8);
    else if (count < 8 && count) {
      std::memcpy(next.data(), words.data(), sizeof(Word));  // The first one also takes the empty places.
      next.fill(next[0]);
      look(0, count);
    }
    return {*std::ranges::min_element(low), *std::ranges::max_element(high)};
  });
}

namespace {
void AppendBytes(std::string_view value, Bytes& out) {
  if (value.size() + 4 > size_t(INT32_MAX) - out.size())
    throw EngineError(ErrorCode::ResourceLimit, "Parquet page exceeds format limit");
  const uint32_t size = value.size();
  for (unsigned shift = 0; shift < 32; shift += 8) out.push_back(std::byte(size >> shift));
  auto bytes = std::as_bytes(std::span(value));
  out.insert(out.end(), bytes.begin(), bytes.end());
}

}  // namespace

bool NumberValues(const PageValues& values, bool add, WriteDictionary& dictionary, std::span<uint32_t> numbers) {
  constexpr auto kBatch = WriteDictionary::kBatch;
  std::array<int64_t, kBatch> words;
  for (size_t begin = 0; begin < numbers.size(); begin += kBatch) {
    const auto count = std::min(kBatch, numbers.size() - begin);
    if (!values.lane) {
      if (!dictionary.Number(values.texts.subspan(begin, count), add, numbers.data() + begin)) return false;
      continue;
    }
    const auto* at = values.words.data() + begin * values.lane;
    if (values.lane == 8) std::memcpy(words.data(), at, count * 8);
    else for (size_t i = 0; i < count; ++i) {
      uint32_t word;
      std::memcpy(&word, at + i * 4, 4);
      words[i] = word;
    }
    if (!dictionary.Number(std::span(words).first(count), add, numbers.data() + begin)) return false;
  }
  return true;
}

void AppendEntries(const WriteDictionary& dictionary, size_t lane, Bytes& out) {
  for (const auto value : dictionary.texts()) AppendBytes(value, out);
  const auto words = dictionary.words();
  if (words.empty()) return;
  const auto before = out.size();
  out.resize(before + words.size() * lane);
  auto* to = out.data() + before;
  if (lane == 8) std::memcpy(to, words.data(), words.size() * 8);
  else for (const auto word : words) {
    const auto half = static_cast<uint32_t>(word);
    std::memcpy(to, &half, 4);
    to += 4;
  }
}

namespace {
unsigned NumberWidth(size_t entries) { return std::bit_width(static_cast<uint32_t>(entries - 1)); }
}  // namespace

size_t MostNumbersSize(size_t count, size_t entries) {
  const auto groups = (count + 7) / 8, header = groups * 2 + 1;
  return 1 + (std::bit_width(header) + 6) / 7 + groups * NumberWidth(entries);
}

void EncodeNumbers(std::span<const uint32_t> numbers, size_t entries, Bytes& out) {
  constexpr auto kBatch = WriteDictionary::kBatch;
  const auto width = NumberWidth(entries);
  out.clear();
  out.reserve(MostNumbersSize(numbers.size(), entries));
  out.push_back(std::byte(width));
  AppendRuns(out, numbers, width, [&](std::span<const uint32_t> values, std::span<std::byte> to) {
    for (size_t begin = 0; begin < values.size(); begin += kBatch)
      PackIds(values.subspan(begin, std::min(kBatch, values.size() - begin)), width, to.subspan(begin / 8 * width));
  });
}

namespace {
// The dictionary of a nested column can only grow while scanning the first page. Stop as soon
// as its payload plus the minimum packed run cannot beat the other encoding.
bool TryDictionary(const PageValues& values, bool first_page, std::shared_ptr<WriteDictionary>& dict,
                   Bytes& dictionary_page, size_t limit, Bytes& ids) {
  constexpr auto kBatch = WriteDictionary::kBatch;
  auto* resource = ids.get_allocator().resource();
  if (first_page) dict = std::allocate_shared<WriteDictionary>(ids.get_allocator(), resource);
  if (!dict) return false;
  if (!first_page && MostNumbersSize(values.size(), dict->size()) >= limit) return false;
  std::pmr::vector<uint32_t> numbers(values.size(), resource);
  // Many dictionaries lose with their first few values, so the first batches are small.
  for (size_t begin = 0, count, step = 16; begin < values.size(); begin += count, step = std::min(4 * step, kBatch)) {
    count = std::min(step, values.size() - begin);
    if (!NumberValues(values.Part(begin, count), first_page, *dict, std::span(numbers).subspan(begin, count))) return false;
    if (first_page && dict->bytes(values.lane) + MostNumbersSize(values.size(), dict->size()) >= limit) {
      dict.reset();
      return false;
    }
  }
  if (first_page) AppendEntries(*dict, values.lane, dictionary_page);
  EncodeNumbers(numbers, dict->size(), ids);
  return true;
}
}  // namespace
ValueEncoding EncodePageValues(Type type, const PageValues& values, bool first_page,
                               std::shared_ptr<WriteDictionary>& dictionary, Bytes& dictionary_page, Bytes& output,
                               int64_t& byte_array_data_bytes, bool try_dictionary) {
  auto* resource = output.get_allocator().resource();
  ValueEncoding best = Plain;
  if (values.empty()) { output.clear(); return best; }
  if (values.lane) {
    Bytes delta(resource), ids(resource);
    if constexpr (std::endian::native == std::endian::little) {
      if ((type == Type::Int32 || type == Type::Date64() || type.id() == TypeId::kTime32) && TryEncodeDelta(output, 32, delta))
        best = Delta;
    }
    const auto limit = best == Delta ? delta.size() : output.size();
    if (try_dictionary && TryDictionary(values, first_page, dictionary, dictionary_page, limit, ids)) {
      output.swap(ids);
      return Dictionary;
    }
    if (best == Delta) output.swap(delta);
  } else {
    Bytes trial(resource);
    std::pmr::vector<int32_t> lengths(resource), prefixes(resource);
    std::string_view previous;
    size_t plain_size = 0, prefix_size = 0;
    lengths.reserve(values.size());
    prefixes.reserve(values.size());
    for (auto v : values.texts) {
      if (v.size() + 4 > size_t(INT32_MAX) - plain_size)
        throw EngineError(ErrorCode::ResourceLimit, "Parquet page exceeds format limit");
      plain_size += 4 + v.size();
      lengths.push_back(v.size());
      const auto prefix = std::mismatch(v.begin(), v.end(), previous.begin(), previous.end()).first - v.begin();
      prefixes.push_back(prefix);
      prefix_size += prefix;
      previous = v;
    }
    const auto data_size = plain_size - 4 * values.size();
    byte_array_data_bytes += data_size;
    EncodeDelta(std::as_bytes(std::span(lengths)), 32, output);
    size_t best_size = plain_size;
    if (output.size() + data_size < best_size) {
      best = DeltaLength;
      best_size = output.size() + data_size;
    }
    for (size_t i = 0; i < lengths.size(); ++i) lengths[i] -= prefixes[i];
    EncodeDelta(std::as_bytes(std::span(prefixes)), 32, trial);
    Bytes suffix_lengths(resource);
    EncodeDelta(std::as_bytes(std::span(lengths)), 32, suffix_lengths);
    const auto suffix_size = trial.size() + suffix_lengths.size() + (data_size - prefix_size);
    if (suffix_size < best_size) {
      best = DeltaBytes;
      best_size = suffix_size;
    }
    Bytes ids(resource);
    if (try_dictionary && TryDictionary(values, first_page, dictionary, dictionary_page, best_size, ids)) {
      output.swap(ids);
      return Dictionary;
    }
    // The length streams determine the winner before we copy any string data.
    output.reserve(best_size);
    if (best == Plain) {
      output.clear();
      for (auto value : values.texts) AppendBytes(value, output);
    } else {
      if (best == DeltaBytes) {
        output.assign(trial.begin(), trial.end());
        output.insert(output.end(), suffix_lengths.begin(), suffix_lengths.end());
      }
      const size_t header = output.size();
      output.resize(best_size);
      auto* dst = output.data() + header;
      for (size_t i = 0; i < values.size(); ++i) {
        const auto value = values.texts[i].substr(best == DeltaBytes ? prefixes[i] : 0);
        if (value.empty()) continue;
        std::memcpy(dst, value.data(), value.size());
        dst += value.size();
      }
    }
  }
  return best;
}
}  // namespace quixote::detail::parquet_write
